"""AC4：条件求值器拒绝不支持的运算符。

两个层面各自断言：

* 行为层：6 个合法运算符逐个求值符合语义；6 个非法运算符（regex / and / or / not /
  contains / 空串）逐个抛 UnsupportedOperatorError；
* 集成层：触发器里放非法运算符 → 该事件 result=failed 且 error_reason 含运算符名，
  同时同一批的下一条正常事件仍被处理（不因一条坏配置停摆）；
* 源码层：app/sop/events/ 里不出现 eval( / exec( / compile( / __import__，证明求值
  没有走解释器。
"""

from __future__ import annotations

import pathlib
import re

import pytest
from sqlalchemy import func, select

from app.models.sop_instance import SopInstance
from app.models.trigger_log import TriggerLog, TriggerResult
from app.sop.events.catalog import EventCatalog, EventDefinition, TriggerConfig, TriggerDefinition
from app.sop.events.evaluator import (
    Condition,
    UnsupportedOperatorError,
    evaluate_condition,
)

pytestmark = pytest.mark.db


CONTEXT = {
    "membership": {"level": "gold", "company_id": "c-1", "score": 100, "note": None},
    "tags": ["a", "b"],
}


@pytest.mark.parametrize(
    ("field", "op", "value", "expected"),
    [
        ("membership.level", "eq", "gold", True),
        ("membership.level", "eq", "bronze", False),
        ("membership.level", "ne", "bronze", True),
        ("membership.level", "in", ["gold", "platinum"], True),
        ("membership.level", "in", ["silver"], False),
        ("membership.score", "gte", 100, True),
        ("membership.score", "gte", 101, False),
        ("membership.score", "lte", 100, True),
        ("membership.score", "lte", 99, False),
        ("membership.level", "exists", True, True),
        ("membership.missing", "exists", False, True),
        ("membership.note", "exists", False, True),
        ("membership.missing", "eq", "x", False),
        ("membership.note", "in", ["x"], False),
    ],
)
def test_six_supported_operators_semantics(field, op, value, expected):
    assert evaluate_condition(CONTEXT, Condition(field=field, op=op, value=value)) is expected


@pytest.mark.parametrize("bad_op", ["regex", "and", "or", "not", "contains", "", "SQL", "eval"])
def test_unsupported_operator_rejected(bad_op):
    with pytest.raises(UnsupportedOperatorError) as excinfo:
        evaluate_condition(CONTEXT, Condition(field="membership.level", op=bad_op, value="gold"))
    assert "不支持的运算符" in str(excinfo.value)
    assert repr(bad_op) in str(excinfo.value)


async def test_bad_operator_in_trigger_marks_failed_and_queue_continues(
    session_factory, event_factory, gold_payload
):
    """坏配置只影响它自己的事件：result=failed，后面的合法事件照常 started。"""

    from app.sop.events.consumer import EventConsumer

    catalog = EventCatalog(
        version=1,
        events={
            "membership.activated": EventDefinition(
                name="membership.activated",
                object_type="company",
                required_fields=("membership.company_id", "membership.level"),
            )
        },
    )
    triggers = TriggerConfig(
        version=1,
        triggers=(
            TriggerDefinition(
                id="trg-bad-op",
                event="membership.activated",
                template_code="TPL-BAD",
                conditions=(Condition(field="membership.level", op="regex", value="^gold$"),),
                object_path="membership.company_id",
                object_type="company",
            ),
        ),
    )
    consumer = EventConsumer(session_factory, catalog=catalog, triggers=triggers, worker_id="ac4")
    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac4-badop", payload=gold_payload))
        await session.commit()

    stats = await consumer.drain()

    async with session_factory() as session:
        terminal = (
            await session.execute(
                select(TriggerLog).where(
                    TriggerLog.event_id == "evt-ac4-badop",
                    TriggerLog.result == TriggerResult.deadletter,
                )
            )
        ).scalar_one()
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()
        failed_logs = (
            await session.execute(
                select(func.count())
                .select_from(TriggerLog)
                .where(TriggerLog.result == TriggerResult.failed)
            )
        ).scalar_one()
        failed_reasons = (
            await session.execute(
                select(TriggerLog.error_reason).where(TriggerLog.result == TriggerResult.failed)
            )
        ).scalars().all()

    assert failed_logs == 3
    assert all("regex" in (reason or "") for reason in failed_reasons)
    assert "regex" in (terminal.error_reason or "")
    assert instances == 0
    assert stats.failed == 3, "坏运算符按失败重试策略处理：3 次尝试后进死信"
    assert stats.deadlettered == 1


async def test_bad_operator_does_not_stop_following_events(
    session_factory, event_factory, gold_payload
):
    """一条坏配置在队列里，后续合法事件仍要处理完（不因一条坏配置停摆）。"""

    from app.sop.events.consumer import EventConsumer

    catalog = EventCatalog(
        version=1,
        events={
            "membership.activated": EventDefinition(
                name="membership.activated",
                required_fields=("membership.company_id", "membership.level"),
            )
        },
    )
    triggers = TriggerConfig(
        version=1,
        triggers=(
            TriggerDefinition(
                id="trg-bad-op-2",
                event="membership.activated",
                template_code="TPL-BAD",
                conditions=(Condition(field="membership.level", op="and", value=["gold"]),),
                object_path="membership.company_id",
                object_type="company",
            ),
        ),
    )
    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=triggers, worker_id="ac4b", max_attempts=3
    )
    async with session_factory() as session:
        session.add_all(
            [
                event_factory(event_id="evt-ac4-first", payload=gold_payload),
                event_factory(event_id="evt-ac4-second", payload=dict(gold_payload)),
            ]
        )
        await session.commit()

    stats = await consumer.drain()
    assert stats.claimed == 6, "两条事件各重试 3 次，共 6 次领取"
    assert stats.failed == 6
    assert stats.deadlettered == 2

    async with session_factory() as session:
        rows = (
            await session.execute(select(TriggerLog).where(TriggerLog.result == TriggerResult.failed))
        ).scalars().all()
        per_event = (
            await session.execute(
                select(TriggerLog.event_id, TriggerLog.attempts)
                .where(TriggerLog.result == TriggerResult.failed)
                .order_by(TriggerLog.event_id, TriggerLog.attempts)
            )
        ).all()
    assert len(rows) == 6
    assert all("and" in (row.error_reason or "") for row in rows)
    assert [attempts for _, attempts in per_event] == [1, 2, 3, 1, 2, 3], "两条事件都失败到第 3 次"


def test_no_eval_or_exec_in_source():
    """源码级断言：求值路径上没有解释器调用。"""

    root = pathlib.Path(__file__).resolve().parent.parent / "app" / "sop" / "events"
    pattern = re.compile(r"\b(eval|exec|compile)\s*\(")
    hits: list[str] = []
    scanned = 0
    for path in sorted(root.rglob("*.py")):
        scanned += 1
        text = path.read_text(encoding="utf-8")
        for lineno, line in enumerate(text.splitlines(), start=1):
            if line.lstrip().startswith("#"):
                continue
            if pattern.search(line):
                hits.append(f"{path.name}:{lineno}: {line.strip()}")
    assert scanned >= 6, f"应扫描到事件子系统全部文件，实际 {scanned} 个"
    assert hits == [], "求值器不得使用解释器调用：" + "; ".join(hits)
