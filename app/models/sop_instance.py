"""SOP 实例表。

真正的实例引擎由其他工单实现（SOP 引擎主体）；本单只负责「条件满足时启动一个实例」，
因此这里保有一张最小实例表与一个可替换的启动接口（app/sop/events/instance_stub.py），
README「对接点」写明替换方式。
"""

from __future__ import annotations

import uuid

from sqlalchemy import ForeignKey, String
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, OrgScopedMixin, TimestampMixin


class SopInstance(Base, TimestampMixin, OrgScopedMixin):
    __tablename__ = "sop_instance"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    template_code: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    trigger_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_event_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, index=True)
    source_event_name: Mapped[str] = mapped_column(String(120), nullable=False)
    object_type: Mapped[str | None] = mapped_column(String(64), nullable=True)
    object_ref: Mapped[str | None] = mapped_column(String(128), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="running")
    context: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    def __repr__(self) -> str:  # pragma: no cover
        return f"<SopInstance {self.template_code} from_event={self.source_event_id}>"
