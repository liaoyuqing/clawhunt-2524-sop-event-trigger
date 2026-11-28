"""sop_trigger_log：事件触发处理结果。

幂等口径（库层唯一约束，不靠应用查重）：

* 部分唯一索引 uq_sop_trigger_log_event_id_ok 覆盖 result in ('started','skipped')
  —— 同一 event_id 只允许存在一条终态成功/终态跳过记录；重复投递时
  insert ... on conflict (event_id) where result in (...) do nothing 返回 0 行，
  消费者据此判定重复，既不重复写日志也不重复启动实例。
* result='failed' 不参与唯一索引：同一事件的每次失败尝试各留一行，保留 1/2/3 次
  尝试的完整历史，便于排查「第三次才成功」这类情况。
* result='deadletter' 同样不参与唯一索引，由消费者保证同一事件只写一次。
"""

from __future__ import annotations

import enum
import uuid

from sqlalchemy import Enum, Index, Integer, String, Text, text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, OrgScopedMixin, TimestampMixin


class TriggerResult(str, enum.Enum):
    started = "started"        # 条件满足，实例已启动
    skipped = "skipped"        # 事件已消费但条件不满足（或无可匹配触发器）
    failed = "failed"          # 本次处理失败，仍会重试
    deadletter = "deadletter"  # 重试耗尽，进入死信


class TriggerLog(Base, TimestampMixin, OrgScopedMixin):
    __tablename__ = "sop_trigger_log"
    __table_args__ = (
        Index(
            "uq_sop_trigger_log_event_id_ok",
            "event_id",
            unique=True,
            postgresql_where=text("result in ('started', 'skipped')"),
        ),
        Index("ix_sop_trigger_log_result_created_at", "result", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    event_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    event_name: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    trigger_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    object_type: Mapped[str | None] = mapped_column(String(64), nullable=True)
    object_ref: Mapped[str | None] = mapped_column(String(128), nullable=True)
    instance_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    result: Mapped[TriggerResult] = mapped_column(
        Enum(TriggerResult, name="sop_trigger_result", native_enum=True),
        nullable=False,
        index=True,
    )
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    matched_condition: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    def __repr__(self) -> str:  # pragma: no cover
        return f"<TriggerLog {self.event_id} {self.result}>"


# 需求原文中的表名写作 sop_trigger_log，类名沿用 TriggerLog，另给别名便于对照
SopTriggerLog = TriggerLog
