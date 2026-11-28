"""配置来源：环境变量优先，其次读文件（不需要连库）。"""

from __future__ import annotations

import json

import pytest

from app.sop.events.catalog import (
    ENV_CATALOG_JSON,
    ENV_TRIGGERS_JSON,
    ConfigError,
    load_catalog,
    load_triggers,
)

ROOT_EVENTS = "config/events.yaml"
ROOT_TRIGGERS = "config/triggers.yaml"


def test_file_source_is_default():
    """不设环境变量时读文件，8 条事件 / 8 条触发配置。"""

    catalog = load_catalog(ROOT_EVENTS)
    triggers = load_triggers(ROOT_TRIGGERS, catalog)
    assert len(catalog.names()) == 8
    assert len(triggers) == 8


def test_env_source_wins_over_file(monkeypatch):
    """设了环境变量就用环境变量里的内容，文件根本不读。"""

    inline_catalog = {
        "version": 1,
        "events": [
            {
                "name": "membership.activated",
                "object_type": "company",
                "required_fields": ["membership.company_id"],
            }
        ],
    }
    monkeypatch.setenv(ENV_CATALOG_JSON, json.dumps(inline_catalog))
    catalog = load_catalog("不存在的路径.yaml")
    assert catalog.names() == ["membership.activated"]
    assert catalog.get("membership.activated").required_fields == ("membership.company_id",)

    inline_triggers = {
        "version": 1,
        "triggers": [
            {
                "id": "trg-from-env",
                "event": "membership.activated",
                "template_code": "TPL-FROM-ENV",
                "conditions": [{"field": "membership.level", "op": "eq", "value": "gold"}],
            }
        ],
    }
    monkeypatch.setenv(ENV_TRIGGERS_JSON, json.dumps(inline_triggers))
    triggers = load_triggers("也不存在的路径.yaml", catalog)
    assert len(triggers) == 1
    assert triggers.triggers[0].id == "trg-from-env"


def test_bad_env_payload_is_rejected(monkeypatch):
    """环境变量里不是合法 JSON 时明确报错，而不是回退到文件把问题掩盖掉。"""

    monkeypatch.setenv(ENV_CATALOG_JSON, "{not json")
    with pytest.raises(ConfigError) as exc:
        load_catalog(ROOT_EVENTS)
    assert ENV_CATALOG_JSON in str(exc.value)

