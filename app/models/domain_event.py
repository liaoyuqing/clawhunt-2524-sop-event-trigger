"""outbox 投递的领域事件（本单消费侧的落地表）。

真实环境中由各模块的 outbox 生产方写入；本单为让消费者可独立运行并提供行级锁语义，
用一张受控收件表承载同样的字段。event_id 在收件层唯一：生产侧重投、上游补发都在写入
那一刻被 on conflict do nothing 吞掉（见 app/sop/events/ingest.py），不会长出重复行；
消费侧再由 sop_trigger_log 的部分唯一索引兜第二层——事件被重新置回 pending 时也不会
起第二个实例。两层判定都在数据库层，不靠应用先查后写。生产方对接方式见
scripts/emit_event.py 与 README「对接点」。
"""

from __future__ import annotations

import enum
import uuid
from datetime import datetime

from sqlalchemy import DateTime, Enum, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, OrgScopedMixin, TimestampMixin


class EventStatus(str, enum.Enum):
    pending = "pending"        # 待消费
    processing = "processing"  # 已被某个消费者领取
    processed = "processed"    # 处理完成（started 或 skipped）
    deadletter = "deadletter"  # 重试耗尽，进入死信


class SopDomainEvent(Base, TimestampMixin, OrgScopedMixin):
    __tablename__ = "sop_domain_event"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # 收件层唯一：生产方重投同一 event_id 不落第二行（见 app/sop/events/ingest.py）。
    # 消费侧的幂等另有一层（sop_trigger_log 的部分唯一索引），两层各管一段。
    event_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, index=True)
    event_name: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    status: Mapped[EventStatus] = mapped_column(
        Enum(EventStatus, name="sop_event_status", native_enum=True),
        nullable=False,
        default=EventStatus.pending,
        index=True,
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    claimed_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return f"<SopDomainEvent {self.event_name} event_id={self.event_id} status={self.status}>"
