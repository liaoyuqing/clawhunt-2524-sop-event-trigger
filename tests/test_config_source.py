"""配置来源：只从环境变量读，没有任何文件兜底（不需要连库）。

这一组用例盯的就是统一约定里那一句「配置只从环境变量读取」：
变量在就用它、变量不在就报错、变量坏了也报错，三条路径都不存在「默默读文件」的分支。
"""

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


def test_env_is_the_only_source(monkeypatch):
    """设了变量就用变量里的内容，整份配置完全由环境变量决定。"""

    monkeypatch.setenv(
        ENV_CATALOG_JSON,
        json.dumps(
            {
                "version": 1,
                "events": [
                    {
                        "name": "membership.activated",
                        "object_type": "company",
                        "required_fields": ["membership.company_id"],
                    }
                ],
            }
        ),
    )
    catalog = load_catalog()
    assert catalog.names() == ["membership.activated"]
    assert catalog.get("membership.activated").required_fields == ("membership.company_id",)

    monkeypatch.setenv(
        ENV_TRIGGERS_JSON,
        json.dumps(
            {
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
        ),
    )
    triggers = load_triggers(catalog)
    assert len(triggers) == 1
    assert triggers.triggers[0].id == "trg-from-env"


def test_missing_env_raises_instead_of_reading_files(monkeypatch):
    """变量缺失时直接报错并点名变量，不会去读仓库里的样例文件。"""

    monkeypatch.delenv(ENV_CATALOG_JSON, raising=False)
    with pytest.raises(ConfigError) as exc:
        load_catalog()
    assert ENV_CATALOG_JSON in str(exc.value)

    monkeypatch.delenv(ENV_TRIGGERS_JSON, raising=False)
    with pytest.raises(ConfigError) as exc2:
        load_triggers()
    assert ENV_TRIGGERS_JSON in str(exc2.value)


def test_bad_env_payload_is_rejected(monkeypatch):
    """变量里不是合法 JSON 时明确报错，而不是回退到别的地方把问题掩盖掉。"""

    monkeypatch.setenv(ENV_CATALOG_JSON, "{not json")
    with pytest.raises(ConfigError) as exc:
        load_catalog()
    assert ENV_CATALOG_JSON in str(exc.value)


def test_non_object_payload_is_rejected(monkeypatch):
    """顶层必须是对象：数组、字符串这些形状在加载期就被挡下。"""

    monkeypatch.setenv(ENV_CATALOG_JSON, "[1, 2, 3]")
    with pytest.raises(ConfigError) as exc:
        load_catalog()
    assert "顶层" in str(exc.value)

    monkeypatch.setenv(ENV_TRIGGERS_JSON, json.dumps({"version": 1, "triggers": "not-a-list"}))
    with pytest.raises(ConfigError) as exc2:
        load_triggers(None)
    assert "triggers" in str(exc2.value)
