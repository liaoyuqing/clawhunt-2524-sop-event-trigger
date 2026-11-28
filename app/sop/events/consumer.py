"""outbox 消费者：批量领取 → 逐条处理 → 落状态。

领取用 PostgreSQL 的 FOR UPDATE SKIP LOCKED：多 worker 并发时每个事件只会被一个
worker 拿到，不会重复处理也不会互相等待。每条事件在独立事务里处理，一条失败不会
把整批回滚。

状态机：

    pending --claim--> processing --成功--> processed (started / skipped)
                                  |
                                  +--失败且 attempts < max_attempts--> pending（等下次重试）
                                  +--失败且 attempts == max_attempts--> deadletter

每次失败都写一条 result=failed 的 sop_trigger_log（保留原因与尝试次数），重试耗尽时
再写一条 result=deadletter 并在 sop_dead_letter 落一条死信记录。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.deadletter import SopDeadLetter
from app.models.domain_event import EventStatus, SopDomainEvent
from app.models.trigger_log import TriggerLog, TriggerResult
from app.sop.events.catalog import EventCatalog, TriggerConfig
from app.sop.events.triggers import ProcessOutcome, process_event

logger = logging.getLogger(__name__)

__all__ = ["ConsumerStats", "EventConsumer", "validate_envelope", "consume_forever"]


@dataclass
class ConsumerStats:
    claimed: int = 0
    started: int = 0
    skipped: int = 0
    failed: int = 0
    duplicate: int = 0
    deadlettered: int = 0
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, object]:
        return {
            "claimed": self.claimed,
            "started": self.started,
            "skipped": self.skipped,
            "failed": self.failed,
            "duplicate": self.duplicate,
            "deadlettered": self.deadlettered,
            "errors": self.errors,
        }


def validate_envelope(event: SopDomainEvent) -> str | None:
    """信封自检：返回错误原因，None 表示结构合法。"""

    if not event.event_name or not str(event.event_name).strip():
        return "事件格式错误：event_name 为空"
    if not event.event_id or not str(event.event_id).strip():
        return "事件格式错误：event_id 为空"
    if not isinstance(event.payload, dict):
        return f"事件格式错误：payload 必须是对象，实际是 {type(event.payload).__name__}"
    return None


class EventConsumer:
    """可注入 session 工厂的消费者，便于测试与多 worker 部署。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        catalog: EventCatalog,
        triggers: TriggerConfig,
        worker_id: str = "sop-consumer",
        max_attempts: int = 3,
        batch_size: int = 10,
        starter=None,
    ) -> None:
        self.session_factory = session_factory
        self.catalog = catalog
        self.triggers = triggers
        self.worker_id = worker_id
        self.max_attempts = max_attempts
        self.batch_size = batch_size
        self.starter = starter

    async def claim(self, session: AsyncSession, limit: int | None = None) -> list[uuid.UUID]:
        """领取一批待处理事件（SKIP LOCKED），返回事件主键。"""

        size = limit or self.batch_size
        rows = (
            await session.execute(
                select(SopDomainEvent.id)
                .where(SopDomainEvent.status == EventStatus.pending)
                .order_by(SopDomainEvent.created_at, SopDomainEvent.id)
                .limit(size)
                .with_for_update(skip_locked=True)
            )
        ).scalars().all()
        if not rows:
            return []
        await session.execute(
            text(
                "update sop_domain_event set status = 'processing', "
                "claimed_by = :worker, claimed_at = now(), attempts = attempts + 1 "
                "where id = any(:ids)"
            ),
            {"worker": self.worker_id, "ids": list(rows)},
        )
        return list(rows)

    async def run_once(self, limit: int | None = None) -> ConsumerStats:
        """处理一批。领取在一个短事务里完成，随后逐条独立事务处理。"""

        stats = ConsumerStats()
        async with self.session_factory() as session:
            async with session.begin():
                claimed = await self.claim(session, limit)
        stats.claimed = len(claimed)
        for event_pk in claimed:
            await self._handle(event_pk, stats)
        return stats

    async def drain(self, *, max_batches: int = 1000) -> ConsumerStats:
        """反复取批直到没有待处理事件（测试与一次性任务用）。"""

        total = ConsumerStats()
        batches = 0
        while batches < max_batches:
            batch = await self.run_once()
            batches += 1
            total.claimed += batch.claimed
            total.started += batch.started
            total.skipped += batch.skipped
            total.failed += batch.failed
            total.duplicate += batch.duplicate
            total.deadlettered += batch.deadlettered
            total.errors.extend(batch.errors)
            if batch.claimed == 0:
                break
        return total

    async def _handle(self, event_pk: uuid.UUID, stats: ConsumerStats) -> None:
        async with self.session_factory() as session:
            async with session.begin():
                event = await session.get(SopDomainEvent, event_pk, with_for_update=True)
                if event is None or event.status != EventStatus.processing:
                    return
                await self._process_one(session, event, stats)

    async def _process_one(
        self, session: AsyncSession, event: SopDomainEvent, stats: ConsumerStats
    ) -> None:
        envelope_error = validate_envelope(event)
        if envelope_error:
            outcome = ProcessOutcome(result=TriggerResult.failed, error=envelope_error)
        else:
            kwargs = {"starter": self.starter} if self.starter else {}
            try:
                outcome = await process_event(
                    session,
                    event,
                    catalog=self.catalog,
                    triggers=self.triggers,
                    **kwargs,
                )
            except Exception as exc:  # noqa: BLE001 - 单条失败不拖垮整批
                logger.warning("event %s 处理异常：%s", event.event_id, exc)
                outcome = ProcessOutcome(
                    result=TriggerResult.failed, error=f"{type(exc).__name__}: {exc}"
                )

        event.last_error = outcome.error

        if outcome.result in (TriggerResult.started, TriggerResult.skipped):
            if outcome.duplicate:
                stats.duplicate += 1
            elif outcome.result is TriggerResult.started:
                stats.started += 1
            else:
                stats.skipped += 1
            event.status = EventStatus.processed
            return

        session.add(
            TriggerLog(
                event_id=event.event_id,
                event_name=event.event_name,
                trigger_id=outcome.trigger_id,
                result=TriggerResult.failed,
                reason="处理失败",
                error_reason=outcome.error or "未知错误",
                attempts=event.attempts,
                org_id=event.org_id,
                site_id=event.site_id,
            )
        )
        await session.flush()
        stats.failed += 1

        if event.attempts >= self.max_attempts:
            await self._deadletter(session, event, outcome.error or "未知错误")
            stats.deadlettered += 1
        else:
            event.status = EventStatus.pending
            event.claimed_by = None
            event.claimed_at = None

    async def _deadletter(
        self, session: AsyncSession, event: SopDomainEvent, error_reason: str
    ) -> None:
        existing = (
            await session.execute(
                select(func.count())
                .select_from(SopDeadLetter)
                .where(SopDeadLetter.event_id == event.event_id)
            )
        ).scalar_one()
        if existing == 0:
            session.add(
                SopDeadLetter(
                    event_id=event.event_id,
                    event_name=event.event_name,
                    payload=event.payload,
                    attempts=event.attempts,
                    error_reason=error_reason,
                    failed_at=datetime.now(timezone.utc),
                    org_id=event.org_id,
                    site_id=event.site_id,
                )
            )
        session.add(
            TriggerLog(
                event_id=event.event_id,
                event_name=event.event_name,
                result=TriggerResult.deadletter,
                reason="重试耗尽，进入死信",
                error_reason=error_reason,
                attempts=event.attempts,
                org_id=event.org_id,
                site_id=event.site_id,
            )
        )
        event.status = EventStatus.deadletter
        event.last_error = error_reason
        await session.flush()


async def consume_forever(consumer: EventConsumer, *, idle_sleep: float = 1.0) -> None:
    """常驻循环（生产入口，测试不调用）。"""

    while True:
        stats = await consumer.run_once()
        if stats.claimed == 0:
            await asyncio.sleep(idle_sleep)
