"""触发日志的响应模型（只读，字段与 sop_trigger_log 对齐）。"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.trigger_log import TriggerResult


class TriggerLogRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_id: str
    event_name: str
    trigger_id: str | None = None
    object_type: str | None = None
    object_ref: str | None = None
    instance_id: uuid.UUID | None = None
    result: TriggerResult
    reason: str | None = None
    error_reason: str | None = None
    attempts: int
    matched_condition: dict[str, Any] | None = None
    org_id: uuid.UUID
    site_id: uuid.UUID | None = None
    created_at: datetime
    updated_at: datetime


class TriggerLogList(BaseModel):
    total: int
    page: int
    page_size: int
    items: list[TriggerLogRead] = Field(default_factory=list)


class TriggerLogPage(BaseModel):
    event_id: str
    attempts: int
    items: list[TriggerLogRead] = Field(default_factory=list)
