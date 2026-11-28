"""SOP 实例启动接口（本单为接口桩）。

真实的 SOP 实例引擎（模板版本、节点调度、工单派发）由 SOP 引擎工单实现。本单只负责
「事件 + 条件 → 是否启动一个实例」，因此把启动动作收敛到一个可替换的入口：

    async def start_instance(session, *, trigger, event, object_ref, org_id, site_id) -> uuid.UUID

对接方式（见 README「对接点」）：把本文件的 start_instance 换成对 SOP 引擎服务的调用，
或让 SOP 引擎实现同一签名后在 app/sop/events/triggers.py 里注入。桩实现只往 sop_instance
写一行记录，字段与真实实例表对齐（template_code / source_event_id / object_ref）。
"""

from __future__ import annotations

import uuid
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.domain_event import SopDomainEvent
from app.models.sop_instance import SopInstance
from app.sop.events.catalog import TriggerDefinition


class InstanceStarter(Protocol):
    """实例启动端口；SOP 引擎工单提供真实实现。"""

    async def __call__(
        self,
        session: AsyncSession,
        *,
        trigger: TriggerDefinition,
        event: SopDomainEvent,
        object_ref: str,
        org_id: uuid.UUID,
        site_id: uuid.UUID | None,
    ) -> uuid.UUID: ...


async def start_instance(
    session: AsyncSession,
    *,
    trigger: TriggerDefinition,
    event: SopDomainEvent,
    object_ref: str,
    org_id: uuid.UUID,
    site_id: uuid.UUID | None,
) -> uuid.UUID:
    """桩实现：写一条 sop_instance 记录并返回实例 id。"""

    instance = SopInstance(
        template_code=trigger.template_code,
        trigger_id=trigger.id,
        source_event_id=event.event_id,
        source_event_name=event.event_name,
        object_type=trigger.object_type,
        object_ref=object_ref,
        org_id=org_id,
        site_id=site_id,
        status="running",
        context={"conditions": [{"field": c.field, "op": c.op, "value": c.value} for c in trigger.conditions]},
    )
    session.add(instance)
    await session.flush()
    return instance.id


__all__ = ["InstanceStarter", "start_instance"]
