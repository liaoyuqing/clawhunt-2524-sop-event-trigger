"""SOP 事件触发：事件收件表、触发日志、实例与死信

Revision ID: 0001_sop_event_trigger
Revises:
Create Date: 2026-11-27

说明：本迁移只建本工单引入的四张表与枚举类型；事件收件表 sop_domain_event 在真实
环境里由 outbox 生产方经收件层写入（写入语句见 app/sop/events/ingest.py），本服务
在 event_id 上建唯一索引，让重投在写入那一刻就被吞掉，并靠它推进状态。
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001_sop_event_trigger"
down_revision = None
branch_labels = None
depends_on = None

EVENT_STATUS = sa.Enum("pending", "processing", "processed", "deadletter", name="sop_event_status")
TRIGGER_RESULT = sa.Enum(
    "started", "skipped", "failed", "deadletter", name="sop_trigger_result"
)


def upgrade() -> None:
    bind = op.get_bind()
    EVENT_STATUS.create(bind, checkfirst=True)
    TRIGGER_RESULT.create(bind, checkfirst=True)

    op.create_table(
        "sop_domain_event",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("event_id", sa.String(128), nullable=False),
        sa.Column("event_name", sa.String(120), nullable=False),
        sa.Column("payload", postgresql.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("status", EVENT_STATUS, nullable=False, server_default="pending"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text()),
        sa.Column("occurred_at", sa.DateTime(timezone=True)),
        sa.Column("claimed_by", sa.String(64)),
        sa.Column("claimed_at", sa.DateTime(timezone=True)),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("created_by", sa.String(64)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
    )
    # 收件层唯一：生产方重投同一 event_id 不落第二行（on conflict do nothing 的判定依据）
    op.create_index("uq_sop_domain_event_event_id", "sop_domain_event", ["event_id"], unique=True)
    op.create_index("ix_sop_domain_event_event_name", "sop_domain_event", ["event_name"])
    op.create_index("ix_sop_domain_event_status", "sop_domain_event", ["status"])
    op.create_index("ix_sop_domain_event_org_id", "sop_domain_event", ["org_id"])
    op.create_index(
        "ix_sop_domain_event_pending",
        "sop_domain_event",
        ["created_at"],
        postgresql_where=sa.text("status = 'pending'"),
    )

    op.create_table(
        "sop_trigger_log",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("event_id", sa.String(128), nullable=False),
        sa.Column("event_name", sa.String(120), nullable=False),
        sa.Column("trigger_id", sa.String(64)),
        sa.Column("object_type", sa.String(64)),
        sa.Column("object_ref", sa.String(128)),
        sa.Column("instance_id", postgresql.UUID(as_uuid=True)),
        sa.Column("result", TRIGGER_RESULT, nullable=False),
        sa.Column("reason", sa.Text()),
        sa.Column("error_reason", sa.Text()),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("matched_condition", postgresql.JSONB),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("created_by", sa.String(64)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_sop_trigger_log_event_id", "sop_trigger_log", ["event_id"])
    op.create_index("ix_sop_trigger_log_event_name", "sop_trigger_log", ["event_name"])
    op.create_index("ix_sop_trigger_log_trigger_id", "sop_trigger_log", ["trigger_id"])
    op.create_index("ix_sop_trigger_log_result", "sop_trigger_log", ["result"])
    op.create_index("ix_sop_trigger_log_org_id", "sop_trigger_log", ["org_id"])
    op.create_index("ix_sop_trigger_log_result_created_at", "sop_trigger_log", ["result", "created_at"])
    # 幂等闸门：同一 event_id 只允许一条终态（started / skipped）记录
    op.create_index(
        "uq_sop_trigger_log_event_id_ok",
        "sop_trigger_log",
        ["event_id"],
        unique=True,
        postgresql_where=sa.text("result in ('started', 'skipped')"),
    )

    op.create_table(
        "sop_instance",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("template_code", sa.String(64), nullable=False),
        sa.Column("trigger_id", sa.String(64)),
        sa.Column("source_event_id", sa.String(128), nullable=False),
        sa.Column("source_event_name", sa.String(120), nullable=False),
        sa.Column("object_type", sa.String(64)),
        sa.Column("object_ref", sa.String(128)),
        sa.Column("status", sa.String(32), nullable=False, server_default="running"),
        sa.Column("context", postgresql.JSONB),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("created_by", sa.String(64)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_sop_instance_template_code", "sop_instance", ["template_code"])
    op.create_index("ix_sop_instance_source_event_id", "sop_instance", ["source_event_id"], unique=True)
    op.create_index("ix_sop_instance_org_id", "sop_instance", ["org_id"])

    op.create_table(
        "sop_dead_letter",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("event_id", sa.String(128), nullable=False),
        sa.Column("event_name", sa.String(120), nullable=False),
        sa.Column("payload", postgresql.JSONB),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="3"),
        sa.Column("error_reason", sa.Text(), nullable=False),
        sa.Column("failed_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("created_by", sa.String(64)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_sop_dead_letter_event_id", "sop_dead_letter", ["event_id"], unique=True)
    op.create_index("ix_sop_dead_letter_org_id", "sop_dead_letter", ["org_id"])


def downgrade() -> None:
    op.drop_table("sop_dead_letter")
    op.drop_table("sop_instance")
    op.drop_table("sop_trigger_log")
    op.drop_table("sop_domain_event")
    bind = op.get_bind()
    TRIGGER_RESULT.drop(bind, checkfirst=True)
    EVENT_STATUS.drop(bind, checkfirst=True)
