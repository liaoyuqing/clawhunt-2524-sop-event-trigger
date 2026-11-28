"""事件目录与触发配置的加载：**只从环境变量读取**，不读任何文件。

部署环境的配置由配置中心序列化成 JSON 注入环境变量：

    SOP_EVENT_CATALOG_JSON   事件目录（JSON）
    SOP_TRIGGER_CONFIG_JSON  触发配置（JSON）

进程里没有任何默认连接串、默认配置内容或本地文件兜底：变量缺失、不是合法 JSON、
顶层不是对象，三种情况都在启动时直接报错并指明变量名（fail fast），绝不静默回退——
否则「跑的是哪份配置」就说不清了。

仓库里 config/*.yaml 是**脱敏的参考样例**（本地起服务、CI 自检时用），不会被运行中的
服务读取；scripts/export_config_env.py 负责把它们转成环境变量导出的形式，见它的文档。

事件目录形状（JSON）：

    {"version": 1,
     "events": [{"name": "membership.activated", "object_type": "company",
                 "required_fields": ["membership.company_id", "membership.level"]}]}

触发配置形状（JSON）：

    {"version": 1,
     "triggers": [{"id": "trg-membership-activated-onboarding",
                   "event": "membership.activated",
                   "template_code": "TPL-MEMBER-ONBOARD",
                   "object_path": "membership.company_id",
                   "object_type": "company",
                   "conditions": [{"field": "membership.level", "op": "in",
                                   "value": ["gold", "platinum"]}],
                   "enabled": true}]}

加载即校验：未知运算符、缺必填字段、事件名不在目录内，都在启动时报错（fail fast），
避免坏配置把队列打成死信风暴。
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any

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
    "parse_catalog",
    "parse_triggers",
    "operators_supported",
]

ENV_CATALOG_JSON = "SOP_EVENT_CATALOG_JSON"
ENV_TRIGGERS_JSON = "SOP_TRIGGER_CONFIG_JSON"


class ConfigError(Exception):
    """配置缺失或不合法。"""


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


def _read_env(env_key: str) -> dict[str, Any]:
    """唯一配置来源：环境变量里的 JSON。缺了就报错，没有任何文件兜底。"""

    raw = os.environ.get(env_key)
    if raw is None or not raw.strip():
        raise ConfigError(
            f"缺少环境变量 {env_key}：配置只从环境变量读取，进程内没有默认值或文件兜底。"
            f"本地起服务可用 scripts/export_config_env.py 生成导出命令。"
        )
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"环境变量 {env_key} 不是合法 JSON：{exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"环境变量 {env_key} 的顶层必须是对象")
    return data


def parse_catalog(data: dict[str, Any], source: str) -> EventCatalog:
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


def parse_triggers(
    data: dict[str, Any],
    source: str,
    catalog: EventCatalog | None,
) -> TriggerConfig:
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


def load_catalog(env_key: str = ENV_CATALOG_JSON) -> EventCatalog:
    """从环境变量加载事件目录。"""

    return parse_catalog(_read_env(env_key), f"{env_key}（环境变量）")


def load_triggers(
    catalog: EventCatalog | None = None,
    env_key: str = ENV_TRIGGERS_JSON,
) -> TriggerConfig:
    """从环境变量加载触发配置。"""

    return parse_triggers(_read_env(env_key), f"{env_key}（环境变量）", catalog)


def operators_supported() -> list[str]:
    return sorted(SUPPORTED_OPERATORS)
