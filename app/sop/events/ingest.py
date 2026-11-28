"""收件层（inbox）落库：把 outbox 投来的事件写进 sop_domain_event。

为什么要有这一层：消费侧的 trigger_log 部分唯一索引保证「同一事件只起一个实例」，
但如果生产方重投，收件表会长出重复行，队列里就会堆积无意义的重复消费（每次都要
空跑一遍求值再撞唯一索引）。收件层再加一道唯一约束，让重投在写入那一刻就被吞掉：

    insert into sop_domain_event (event_id, ...) values (...)
      on conflict (event_id) do nothing returning id

返回 0 行 = 这条事件已经收过（生产方重投或上游补发），调用方拿 ingested=False 即可，
既不报错也不产生第二行。两层防线各管一段：

    收件层唯一约束  → 重投不落行（省掉无意义的重复消费）
    trigger_log 唯一 → 已经处理过的事件被重新置回 pending 时，不会起第二个实例

两者都不依赖应用先查后写，判定都在数据库层（并发下才有效）。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.domain_event import EventStatus, SopDomainEvent

__all__ = ["IngestResult", "ingest_event"]


@dataclass
class IngestResult:
    """收件结果：ingested=False 表示该 event_id 之前已经收过。"""

    ingested: bool
    event_id: str
    row_id: uuid.UUID | None = None


async def ingest_event(
    session: AsyncSession,
    *,
    event_id: str,
    event_name: str,
    payload: dict[str, Any],
    org_id: uuid.UUID,
    site_id: uuid.UUID | None = None,
) -> IngestResult:
    """幂等写入一条收件记录；重复投递返回 ingested=False，不产生第二行。"""

    stmt = (
        pg_insert(SopDomainEvent)
        .values(
            event_id=event_id,
            event_name=event_name,
            payload=payload,
            status=EventStatus.pending,
            attempts=0,
            occurred_at=datetime.now(timezone.utc),
            org_id=org_id,
            site_id=site_id,
        )
        .on_conflict_do_nothing(index_elements=[SopDomainEvent.event_id])
        .returning(SopDomainEvent.id)
    )
    row_id = (await session.execute(stmt)).scalar_one_or_none()
    return IngestResult(ingested=row_id is not None, event_id=event_id, row_id=row_id)
