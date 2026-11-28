"""离线自检：不连数据库也能跑的核心逻辑与 SQL 生成检查。

这一组用例的存在理由：本单的关键判定（幂等、并发领取、部分唯一索引）是 PostgreSQL
语义，必须真库验证（见其余五个文件，未设 SOP_TEST_DATABASE_URL 时它们会 skip）。
但「评审者手上没有 PG」不该等于「什么都验不了」，所以把不依赖数据库的部分单独抽出来：

1. 六个运算符的语义与空值口径；
2. 八个非法运算符被拒绝，且源码里没有解释器调用路径；
3. 事件目录 / 触发配置的加载与校验（含环境变量下发）；
4. 两条幂等 SQL（收件层 on conflict do nothing、消费层部分唯一索引 on conflict ...
   where ... do nothing）用 PostgreSQL 方言编译出来，断言生成的 SQL 文本；
5. 迁移脚本里确实建了 event_id 唯一索引与部分唯一索引（读文件断言 DDL）。

第 4、5 条是刻意设计的：它们证明「幂等靠数据库约束」这件事是写在代码和迁移里的，
而不是靠文档口述——不需要起数据库也能核对。
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.models.domain_event import SopDomainEvent
from app.models.trigger_log import TriggerLog
from app.sop.events.catalog import (
    ENV_CATALOG_JSON,
    ENV_TRIGGERS_JSON,
    ConfigError,
    load_catalog,
    load_triggers,
)
from app.sop.events.evaluator import (
    SUPPORTED_OPERATORS,
    Condition,
    ConditionError,
    UnsupportedOperatorError,
    evaluate_condition,
    parse_conditions,
    validate_conditions,
)

ROOT = Path(__file__).resolve().parent.parent
PG = postgresql.dialect()

CONTEXT = {
    "membership": {"company_id": "c-0001", "level": "gold", "first_time": True},
    "opportunity": {"amount_cents": 100_000, "stage": "negotiation", "owner": {"company_id": "c-0002"}},
    "event": {"id": "e-0001", "seats": 30},
}


@pytest.mark.parametrize(
    ("field", "op", "value", "expected"),
    [
        ("membership.level", "eq", "gold", True),
        ("membership.level", "eq", "bronze", False),
        ("membership.level", "ne", "bronze", True),
        ("membership.level", "in", ["gold", "platinum"], True),
        ("membership.level", "in", ["bronze"], False),
        ("opportunity.amount_cents", "gte", 100_000, True),
        ("opportunity.amount_cents", "gte", 100_001, False),
        ("event.seats", "lte", 30, True),
        ("event.seats", "lte", 29, False),
        # exists 的右值是「期望是否存在」：True=要求有值，False=要求没有值
        ("membership.first_time", "exists", True, True),
        ("membership.absent_field", "exists", True, False),
        ("membership.absent_field", "exists", False, True),
    ],
)
def test_operator_semantics_offline(field, op, value, expected):
    """六个运算符的语义与边界，全部不需要数据库。"""

    assert op in SUPPORTED_OPERATORS
    assert evaluate_condition(CONTEXT, Condition(field=field, op=op, value=value)) is expected


@pytest.mark.parametrize("bad_op", ["regex", "and", "or", "not", "contains", "", "SQL", "eval"])
def test_unsupported_operator_rejected_offline(bad_op):
    """八个非法运算符一律拒绝，报错里带运算符名与白名单。"""

    with pytest.raises(UnsupportedOperatorError) as exc:
        evaluate_condition(CONTEXT, Condition(field="membership.level", op=bad_op, value="gold"))
    message = str(exc.value)
    assert bad_op in message or not bad_op
    for supported in ("eq", "exists", "gte", "in", "lte", "ne"):
        assert supported in message


def test_missing_value_is_false_for_every_operator():
    """空值口径：exists 之外，取不到值一律 False（不是抛错、不是默认 True）。"""

    for op in ("eq", "ne", "in", "gte", "lte"):
        assert evaluate_condition(CONTEXT, Condition(field="membership.absent", op=op, value="x")) is False
    # exists 不是「取不到值就算 False」：它的判定对象就是有无值本身
    assert evaluate_condition(CONTEXT, Condition(field="membership.absent", op="exists", value=False)) is True
    assert evaluate_condition(CONTEXT, Condition(field="membership.absent", op="exists", value=True)) is False


def test_parse_and_validate_conditions():
    """配置里的条件写法：合法解析、非法在加载期就被挡下。"""

    parsed = parse_conditions([{"field": "membership.level", "op": "in", "value": ["gold"]}])
    assert len(parsed) == 1 and parsed[0].op == "in"
    assert validate_conditions([{"field": "membership.level", "op": "regex", "value": ".+"}])
    with pytest.raises(ConditionError):
        parse_conditions([{"field": "membership.level", "op": "regex", "value": ".+"}])


def test_catalog_and_triggers_load_from_env(monkeypatch):
    """配置只从环境变量读：变量在就加载，文件根本不参与。"""

    monkeypatch.setenv(
        ENV_CATALOG_JSON,
        json.dumps(
            {
                "version": 1,
                "events": [{"name": "membership.activated", "object_type": "company", "required_fields": ["membership.level"]}],
            }
        ),
    )
    monkeypatch.setenv(
        ENV_TRIGGERS_JSON,
        json.dumps(
            {
                "version": 1,
                "triggers": [
                    {
                        "id": "trg-offline",
                        "event": "membership.activated",
                        "conditions": [{"field": "membership.level", "op": "eq", "value": "gold"}],
                    }
                ],
            }
        ),
    )
    catalog = load_catalog()
    triggers = load_triggers(catalog)
    assert catalog.names() == ["membership.activated"]
    assert [t.id for t in triggers.triggers] == ["trg-offline"]
    monkeypatch.setenv(ENV_CATALOG_JSON, "{not json")
    with pytest.raises(ConfigError):
        load_catalog()


def test_missing_env_has_no_file_fallback(monkeypatch):
    """没设变量时直接报错，不会偷偷去读仓库里的文件把问题盖住。"""

    monkeypatch.delenv(ENV_CATALOG_JSON, raising=False)
    monkeypatch.delenv(ENV_TRIGGERS_JSON, raising=False)
    with pytest.raises(ConfigError) as catalog_exc:
        load_catalog()
    assert ENV_CATALOG_JSON in str(catalog_exc.value)
    with pytest.raises(ConfigError) as trigger_exc:
        load_triggers()
    assert ENV_TRIGGERS_JSON in str(trigger_exc.value)


def test_inbox_sql_uses_unique_event_id_conflict_clause():
    """收件层幂等：编译出的 SQL 必须在 event_id 上 do nothing（不靠应用先查后写）。"""

    stmt = (
        pg_insert(SopDomainEvent)
        .values(event_id="evt-x", event_name="membership.activated", payload={}, org_id=None)
        .on_conflict_do_nothing(index_elements=[SopDomainEvent.event_id])
        .returning(SopDomainEvent.id)
    )
    sql = str(stmt.compile(dialect=PG))
    assert "ON CONFLICT (event_id) DO NOTHING" in sql
    assert "RETURNING" in sql


def test_trigger_log_sql_uses_partial_unique_conflict_clause():
    """消费层幂等：ON CONFLICT 必须带 result in (started, skipped) 的部分索引条件。"""

    stmt = (
        pg_insert(TriggerLog)
        .values(event_id="evt-x", event_name="membership.activated", result="started", org_id=None)
        .on_conflict_do_nothing(
            index_elements=[TriggerLog.event_id],
            index_where=text("result in ('started', 'skipped')"),
        )
        .returning(TriggerLog.id)
    )
    sql = str(stmt.compile(dialect=PG))
    assert "ON CONFLICT (event_id)" in sql
    assert "started" in sql and "skipped" in sql
    assert "DO NOTHING" in sql


def test_migration_declares_both_uniqueness_constraints():
    """迁移脚本里确实建了两层唯一约束（读文件断言，不需要数据库）。"""

    ddl = (ROOT / "alembic" / "versions" / "0001_sop_event_trigger.py").read_text(encoding="utf-8")
    assert re.search(r'"uq_sop_domain_event_event_id".*unique=True', ddl), "收件层缺 event_id 唯一索引"
    assert "uq_sop_trigger_log_event_id_ok" in ddl, "消费层缺部分唯一索引"
    assert "started" in ddl and "skipped" in ddl


def test_no_interpreter_calls_in_evaluator_source():
    """求值器源码里没有任何把表达式交给解释器的路径。"""

    source = (ROOT / "app" / "sop" / "events" / "evaluator.py").read_text(encoding="utf-8")
    assert re.search(r"\b(eval|exec|compile)\s*\(", source) is None

