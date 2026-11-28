"""trigger_config 匹配与实例启动。

对一个事件的处理分四步，每步的结果都落到 sop_trigger_log：

1. 事件目录查表：事件名不在目录内 → failed（未知事件，可重试，重试耗尽进死信）；
2. 必填字段自检：required_fields 有缺失 → failed（格式错误）；
3. 取该事件的候选触发器（按配置顺序）；无条件满足的 → skipped，reason 写明原因；
4. 命中 → 落一条 started 日志（幂等闸门）→ 启动实例 → 回填 instance_id。

幂等口径：第 4 步的日志插入用 ``on conflict (event_id) where result in
('started','skipped') do nothing returning id``；返回 0 行说明该事件已有终态记录，
本次既不起实例也不重复写日志，直接返回 duplicate。

多触发器口径：同一事件配了多个触发器且都满足时，按配置顺序取第一条启动（默认
first 策略），reason 里写明其余命中的触发器 id，便于后续扩展成 all 策略。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.domain_event import SopDomainEvent
from app.models.trigger_log import TriggerLog, TriggerResult
from app.sop.events import instance_stub
from app.sop.events.catalog import EventCatalog, TriggerConfig, TriggerDefinition
from app.sop.events.evaluator import ConditionError, evaluate_all

__all__ = ["ProcessOutcome", "process_event", "TERMINAL_RESULTS"]

TERMINAL_RESULTS = ("started", "skipped")


@dataclass
class ProcessOutcome:
    """单次处理的结果，供消费者决定事件状态与重试。"""

    result: TriggerResult
    reason: str | None = None
    error: str | None = None
    instance_id: uuid.UUID | None = None
    trigger_id: str | None = None
    duplicate: bool = False


async def _insert_terminal_log(
    session: AsyncSession,
    *,
    event: SopDomainEvent,
    trigger: TriggerDefinition | None,
    result: str,
    reason: str | None,
    object_ref: str | None,
    matched: dict[str, Any] | None,
) -> uuid.UUID | None:
    """插入终态日志；命中唯一索引返回 None（= 该事件已有终态记录）。"""

    stmt = (
        pg_insert(TriggerLog)
        .values(
            event_id=event.event_id,
            event_name=event.event_name,
            trigger_id=trigger.id if trigger else None,
            object_type=(trigger.object_type if trigger else None),
            object_ref=object_ref,
            result=result,
            reason=reason,
            attempts=max(1, event.attempts),
            matched_condition=matched,
            org_id=event.org_id,
            site_id=event.site_id,
        )
        .on_conflict_do_nothing(
            index_elements=[TriggerLog.event_id],
            index_where=text("result in ('started', 'skipped')"),
        )
        .returning(TriggerLog.id)
    )
    row = (await session.execute(stmt)).scalar_one_or_none()
    return row


async def process_event(
    session: AsyncSession,
    event: SopDomainEvent,
    *,
    catalog: EventCatalog,
    triggers: TriggerConfig,
    starter=instance_stub.start_instance,
    strict_start: bool = False,
) -> ProcessOutcome:
    """在一个事务内处理单个事件。异常由调用方捕获并转成 failed。"""

    definition = catalog.get(event.event_name)
    if definition is None:
        return ProcessOutcome(
            result=TriggerResult.failed,
            error=f"事件 {event.event_name} 不在事件目录中",
        )

    missing = definition.missing_fields(event.payload or {})
    if missing:
        return ProcessOutcome(
            result=TriggerResult.failed,
            error=f"事件格式错误：缺少必填字段 {missing}",
        )

    candidates = triggers.candidates(event.event_name)
    if not candidates:
        log_id = await _insert_terminal_log(
            session,
            event=event,
            trigger=None,
            result=TriggerResult.skipped.value,
            reason="无匹配的触发配置",
            object_ref=None,
            matched=None,
        )
        if log_id is None:
            return ProcessOutcome(result=TriggerResult.skipped, duplicate=True, reason="重复投递，已存在终态记录")
        return ProcessOutcome(result=TriggerResult.skipped, reason="无匹配的触发配置")

    satisfied: list[tuple[TriggerDefinition, Any]] = []
    unevaluated: list[str] = []
    for trigger in candidates:
        try:
            outcome = evaluate_all(event.payload or {}, list(trigger.conditions))
        except ConditionError as exc:
            return ProcessOutcome(
                result=TriggerResult.failed,
                error=f"触发器 {trigger.id} 条件求值失败：{exc}",
                trigger_id=trigger.id,
            )
        if outcome.failed_reason:
            return ProcessOutcome(
                result=TriggerResult.failed,
                error=outcome.failed_reason,
                trigger_id=trigger.id,
            )
        if outcome.matched:
            satisfied.append((trigger, outcome))
        else:
            unevaluated.append(trigger.id)

    if not satisfied:
        reason = "条件不满足"
        log_id = await _insert_terminal_log(
            session,
            event=event,
            trigger=candidates[0],
            result=TriggerResult.skipped.value,
            reason=reason,
            object_ref=None,
            matched={"triggers_evaluated": [t.id for t in candidates], "triggers_unmatched": unevaluated},
        )
        if log_id is None:
            return ProcessOutcome(result=TriggerResult.skipped, duplicate=True, reason="重复投递，已存在终态记录")
        return ProcessOutcome(result=TriggerResult.skipped, reason=reason)

    trigger, outcome = satisfied[0]
    matched_meta = {
        "triggers_satisfied": [t.id for t, _ in satisfied],
        "conditions": outcome.detail,
    }
    if len(satisfied) > 1:
        matched_meta["policy"] = "first"

    object_ref = None
    if trigger.object_path:
        from app.sop.events.evaluator import resolve_path

        found, value = resolve_path(event.payload or {}, trigger.object_path)
        if not found:
            return ProcessOutcome(
                result=TriggerResult.failed,
                error=f"事件格式错误：object_path {trigger.object_path} 取不到值",
                trigger_id=trigger.id,
            )
        object_ref = str(value)

    # 终态日志与实例启动放在同一个 SAVEPOINT 里：启动失败必须连带回滚那条 started
    # 日志，否则重试时会因为「已有终态记录」被误判成重复投递，实例永远不会补上。
    async with session.begin_nested():
        log_id = await _insert_terminal_log(
            session,
            event=event,
            trigger=trigger,
            result=TriggerResult.started.value,
            reason="条件满足",
            object_ref=object_ref,
            matched=matched_meta,
        )
        if log_id is None:
            return ProcessOutcome(
                result=TriggerResult.started, duplicate=True, reason="重复投递，已存在终态记录"
            )

        instance_id = await starter(
            session,
            trigger=trigger,
            event=event,
            object_ref=object_ref or "",
            org_id=event.org_id,
            site_id=event.site_id,
        )
        await session.execute(
            text("update sop_trigger_log set instance_id = :iid where id = :lid"),
            {"iid": instance_id, "lid": log_id},
        )
    return ProcessOutcome(
        result=TriggerResult.started,
        reason="条件满足",
        instance_id=instance_id,
        trigger_id=trigger.id,
    )
