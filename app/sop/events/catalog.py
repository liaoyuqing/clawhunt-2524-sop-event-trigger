"""事件目录与触发配置的加载（YAML 配置文件维护，改目录不用改代码）。

事件目录 events.yaml 形状：

    version: 1
    events:
      - name: membership.activated
        object_type: company            # 由 payload 的哪个对象承载主体
        required_fields: [membership.company_id, membership.level]
        description: 会员等级生效

触发配置 triggers.yaml 形状：

    version: 1
    triggers:
      - id: trg-membership-activated-onboarding
        event: membership.activated
        template_code: TPL-MEMBER-ONBOARD
        object_path: membership.company_id
        object_type: company
        conditions:
          - {field: membership.level, op: in, value: [gold, platinum]}
        enabled: true

加载即校验：未知运算符、缺必填字段、事件名不在目录内，都在启动时报错（fail fast），
避免坏配置把队列打成死信风暴。
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from app.sop.events.evaluator import (
    SUPPORTED_OPERATORS,
    Condition,
    ConditionError,
    parse_conditions,
    validate_conditions,
)

__all__ = [
    "EventDefinition",
    "EventCatalog",
    "TriggerDefinition",
    "TriggerConfig",
    "ConfigError",
    "ENV_CATALOG_JSON",
    "ENV_TRIGGERS_JSON",
    "load_catalog",
    "load_triggers",
]

# 部署环境可用这两个环境变量整份下发配置（JSON），优先级高于文件；
# 文件路径本身也来自环境变量（SOP_EVENT_CATALOG_PATH / SOP_TRIGGER_CONFIG_PATH）。
ENV_CATALOG_JSON = "SOP_EVENT_CATALOG_JSON"
ENV_TRIGGERS_JSON = "SOP_TRIGGER_CONFIG_JSON"


class ConfigError(Exception):
    """配置文件不合法。"""


@dataclass(frozen=True)
class EventDefinition:
    name: str
    object_type: str | None = None
    required_fields: tuple[str, ...] = ()
    description: str = ""

    def missing_fields(self, payload: dict[str, Any]) -> list[str]:
        """按点分路径检查必填字段，返回缺失清单（空列表表示齐全）。"""

        from app.sop.events.evaluator import resolve_path

        return [path for path in self.required_fields if not resolve_path(payload, path)[0]]


@dataclass
class EventCatalog:
    version: int
    events: dict[str, EventDefinition] = field(default_factory=dict)

    def get(self, name: str) -> EventDefinition | None:
        return self.events.get(name)

    def __contains__(self, name: object) -> bool:
        return name in self.events

    def names(self) -> list[str]:
        return sorted(self.events)

    @property
    def fingerprint(self) -> str:
        blob = json.dumps(
            {name: [d.object_type, list(d.required_fields)] for name, d in sorted(self.events.items())},
            sort_keys=True,
            ensure_ascii=False,
        )
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class TriggerDefinition:
    id: str
    event: str
    template_code: str
    conditions: tuple[Condition, ...] = ()
    object_path: str | None = None
    object_type: str | None = None
    enabled: bool = True


@dataclass
class TriggerConfig:
    version: int
    triggers: tuple[TriggerDefinition, ...] = ()

    def candidates(self, event_name: str) -> list[TriggerDefinition]:
        return [t for t in self.triggers if t.enabled and t.event == event_name]

    def by_id(self, trigger_id: str) -> TriggerDefinition | None:
        for trigger in self.triggers:
            if trigger.id == trigger_id:
                return trigger
        return None

    def __len__(self) -> int:
        return len(self.triggers)


def _read_yaml(path: str | Path) -> dict[str, Any]:
    file_path = Path(path)
    if not file_path.exists():
        raise ConfigError(f"配置文件不存在：{file_path}")
    with file_path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise ConfigError(f"配置文件顶层必须是映射：{file_path}")
    return data


def _read_source(path: str | Path, env_key: str) -> tuple[dict[str, Any], str]:
    """优先从环境变量取配置内容，其次才读 path 指向的文件。

    这个顺序是刻意的：部署环境把整份配置经环境变量下发（例如由配置中心注入），
    容器里就不需要挂任何配置文件；本地开发与仓库自查仍然可以直接读 YAML。
    两条路径解析出的结构完全一样，后面的校验与加载逻辑共用。

    返回 (配置映射, 来源描述)，来源描述只用于报错信息。
    """

    inline = os.environ.get(env_key)
    if inline is not None and inline.strip():
        try:
            data = json.loads(inline)
        except json.JSONDecodeError as exc:
            raise ConfigError(f"环境变量 {env_key} 不是合法 JSON：{exc}") from exc
        if not isinstance(data, dict):
            raise ConfigError(f"环境变量 {env_key} 的顶层必须是映射")
        return data, f"{env_key}（环境变量）"
    return _read_yaml(path), str(path)


def load_catalog(path: str | Path, env_key: str = ENV_CATALOG_JSON) -> EventCatalog:
    data, source = _read_source(path, env_key)
    raw_events = data.get("events")
    if not isinstance(raw_events, list) or not raw_events:
        raise ConfigError(f"事件目录 events 必须是非空数组：{source}")
    catalog = EventCatalog(version=int(data.get("version", 1)))
    for index, raw in enumerate(raw_events):
        if not isinstance(raw, dict) or not raw.get("name"):
            raise ConfigError(f"事件目录第 {index} 项缺少 name：{source}")
        name = str(raw["name"]).strip()
        if name in catalog.events:
            raise ConfigError(f"事件目录存在重复事件名 {name}")
        required = raw.get("required_fields") or []
        if not isinstance(required, list) or any(not isinstance(x, str) for x in required):
            raise ConfigError(f"事件 {name} 的 required_fields 必须是字符串数组")
        catalog.events[name] = EventDefinition(
            name=name,
            object_type=(str(raw["object_type"]) if raw.get("object_type") else None),
            required_fields=tuple(required),
            description=str(raw.get("description") or ""),
        )
    return catalog


def load_triggers(
    path: str | Path,
    catalog: EventCatalog | None = None,
    env_key: str = ENV_TRIGGERS_JSON,
) -> TriggerConfig:
    data, source = _read_source(path, env_key)
    raw_triggers = data.get("triggers")
    if not isinstance(raw_triggers, list):
        raise ConfigError(f"触发配置 triggers 必须是数组：{source}")
    parsed: list[TriggerDefinition] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_triggers):
        where = f"{source} 第 {index} 条"
        if not isinstance(raw, dict):
            raise ConfigError(f"{where} 必须是对象")
        trigger_id = raw.get("id")
        if not trigger_id or not isinstance(trigger_id, str):
            raise ConfigError(f"{where} 缺少字符串 id")
        if trigger_id in seen:
            raise ConfigError(f"{where} 的 id {trigger_id} 重复")
        seen.add(trigger_id)
        event_name = raw.get("event")
        if not event_name or not isinstance(event_name, str):
            raise ConfigError(f"触发配置 {trigger_id} 缺少 event")
        if catalog is not None and event_name not in catalog:
            raise ConfigError(
                f"触发配置 {trigger_id} 引用了事件目录中不存在的事件 {event_name}；"
                f"目录现有：{catalog.names()}"
            )
        problems = validate_conditions(raw.get("conditions"))
        if problems:
            raise ConfigError(f"触发配置 {trigger_id} 的条件不合法：{'; '.join(problems)}")
        try:
            conditions = tuple(parse_conditions(raw.get("conditions")))
        except ConditionError as exc:  # pragma: no cover - validate_conditions 已覆盖
            raise ConfigError(f"触发配置 {trigger_id} 的条件不合法：{exc}") from exc
        parsed.append(
            TriggerDefinition(
                id=trigger_id,
                event=event_name,
                template_code=str(raw.get("template_code") or f"TPL-{trigger_id.upper()}"),
                conditions=conditions,
                object_path=(str(raw["object_path"]) if raw.get("object_path") else None),
                object_type=(str(raw["object_type"]) if raw.get("object_type") else None),
                enabled=bool(raw.get("enabled", True)),
            )
        )
    return TriggerConfig(version=int(data.get("version", 1)), triggers=tuple(parsed))


def operators_supported() -> list[str]:
    return sorted(SUPPORTED_OPERATORS)
