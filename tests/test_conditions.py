"""AC1：条件满足的事件启动实例，条件不满足的事件记为 skipped。"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import func, select

from app.models.sop_instance import SopInstance
from app.models.trigger_log import TriggerLog, TriggerResult

pytestmark = pytest.mark.db


async def _counts(session) -> tuple[int, int]:
    instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()
    logs = (await session.execute(select(func.count()).select_from(TriggerLog))).scalar_one()
    return instances, logs


async def test_condition_met_starts_instance_and_unmet_is_skipped(
    session_factory, catalog, trigger_config, event_factory, gold_payload, bronze_payload
):
    """gold 命中 → started 且实例 +1；bronze 不命中 → skipped 且实例不变（成对）。"""

    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac1"
    )
    async with session_factory() as session:
        session.add_all(
            [
                event_factory(event_id="evt-ac1-gold", payload=gold_payload),
                event_factory(event_id="evt-ac1-bronze", payload=bronze_payload),
            ]
        )
        await session.commit()

    stats = await consumer.drain()
    assert stats.started == 1, stats.as_dict()
    assert stats.skipped == 1, stats.as_dict()

    async with session_factory() as session:
        gold_log = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-ac1-gold"))
        ).scalar_one()
        bronze_log = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-ac1-bronze"))
        ).scalar_one()
        instances = (await session.execute(select(SopInstance))).scalars().all()

    assert gold_log.result is TriggerResult.started
    assert gold_log.instance_id is not None
    assert gold_log.object_ref == "c-0001"
    assert gold_log.object_type == "company"
    assert bronze_log.result is TriggerResult.skipped
    assert bronze_log.reason == "条件不满足"
    assert bronze_log.instance_id is None
    assert bronze_log.reason != gold_log.reason
    assert len(instances) == 1, "只有命中条件的事件才启动实例"
    assert instances[0].source_event_id == "evt-ac1-gold"
    assert instances[0].template_code == "TPL-MEMBER-ONBOARD"
    assert instances[0].object_ref == "c-0001"
    assert gold_log.event_id != bronze_log.event_id


@pytest.mark.parametrize(
    ("amount", "expected"),
    [(99_999, TriggerResult.skipped), (100_000, TriggerResult.started), (100_001, TriggerResult.started)],
)
async def test_gte_boundary_includes_equal(
    session_factory, catalog, trigger_config, event_factory, amount, expected
):
    """gte 的边界含等于：99999 跳过、100000 启动、100001 启动。"""

    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id=f"ac1-gte-{amount}"
    )
    event_id = f"evt-ac1-amount-{amount}"
    payload = {
        "opportunity": {
            "id": f"opp-{amount}",
            "owner": {"company_id": "c-0003"},
            "amount_cents": amount,
            "stage": "negotiation",
        },
    }
    async with session_factory() as session:
        session.add(event_factory(event_id=event_id, event_name="opportunity.created", payload=payload))
        await session.commit()

    await consumer.drain()

    async with session_factory() as session:
        log = (await session.execute(select(TriggerLog).where(TriggerLog.event_id == event_id))).scalar_one()
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()

    assert log.result is expected
    assert instances == (1 if expected is TriggerResult.started else 0)
    if expected is TriggerResult.skipped:
        assert log.reason == "条件不满足"


async def test_multi_condition_all_must_match(
    session_factory, catalog, trigger_config, event_factory
):
    """同一条触发器的多个条件之间是 AND：只满足一条仍判 skipped。"""

    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac1-and"
    )
    payload = {
        "membership": {
            "company_id": "c-0004",
            "level": "gold",
            "first_time": False,  # 第二条条件不满足
        }
    }
    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac1-and", payload=payload))
        await session.commit()
    await consumer.drain()

    async with session_factory() as session:
        log = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-ac1-and"))
        ).scalar_one()
    assert log.result is TriggerResult.skipped
    assert log.reason == "条件不满足"
    assert log.matched_condition["triggers_unmatched"] == ["trg-membership-activation-onboarding"]


async def test_empty_condition_set_matches(
    session_factory, catalog, trigger_config, event_factory
):
    """无条件触发器（exists 型）视为满足：event.cancelled 只要求 event.id 存在。"""

    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac1-exists"
    )
    async with session_factory() as session:
        session.add(
            event_factory(
                event_id="evt-ac1-cancel",
                event_name="event.cancelled",
                payload={"event": {"id": "evt-9001"}},
            )
        )
        await session.commit()
    await consumer.drain()

    async with session_factory() as session:
        log = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-ac1-cancel"))
        ).scalar_one()
    assert log.result is TriggerResult.started
    assert log.instance_id is not None
