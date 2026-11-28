"""AC3：格式错误的事件重试 3 次后进入死信。

成对断言（只证明「会重试」不够，还要证明「不会无限重试」「不会拖死队列」）：

1. 前 3 次失败各写一条 failed 日志，attempts 依次为 1/2/3；
2. 第 3 次失败后事件状态为 deadletter，再消费不再被领取（attempts 不再增长）；
3. 死信表恰好 1 行，error_reason 非空；
4. 同期投递的合法事件不受影响（仍 started）—— 死信不阻塞队列；
5. 反向用例：前两次失败、第三次成功 → started，attempts == 3，且不进死信。
"""

from __future__ import annotations

import pytest
from sqlalchemy import func, select

from app.models.deadletter import SopDeadLetter
from app.models.domain_event import EventStatus, SopDomainEvent
from app.models.sop_instance import SopInstance
from app.models.trigger_log import TriggerLog, TriggerResult

pytestmark = pytest.mark.db


def _malformed_payload() -> dict:
    """缺 membership.level（事件目录 required_fields 之一）→ 判定格式错误。"""

    return {"membership": {"company_id": "c-bad-1"}}


async def test_malformed_event_retries_three_times_then_deadletters(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac3", max_attempts=3
    )
    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac3-bad", payload=_malformed_payload()))
        session.add(event_factory(event_id="evt-ac3-good", payload=gold_payload))
        await session.commit()

    stats = await consumer.drain()
    assert stats.deadlettered == 1
    assert stats.started == 1, "同批合法事件必须照常启动，死信不阻塞队列"

    async with session_factory() as session:
        failed_rows = (
            await session.execute(
                select(TriggerLog)
                .where(TriggerLog.event_id == "evt-ac3-bad", TriggerLog.result == TriggerResult.failed)
                .order_by(TriggerLog.attempts)
            )
        ).scalars().all()
        dl_rows = (await session.execute(select(SopDeadLetter))).scalars().all()
        dead_log = (
            await session.execute(
                select(TriggerLog).where(
                    TriggerLog.event_id == "evt-ac3-bad", TriggerLog.result == TriggerResult.deadletter
                )
            )
        ).scalar_one()
        bad_event = (
            await session.execute(select(SopDomainEvent).where(SopDomainEvent.event_id == "evt-ac3-bad"))
        ).scalars().first()
        good_log = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-ac3-good"))
        ).scalar_one()

    assert [row.attempts for row in failed_rows] == [1, 2, 3]
    assert all(row.error_reason and "必填字段" in row.error_reason for row in failed_rows)
    assert len(dl_rows) == 1
    assert dl_rows[0].event_id == "evt-ac3-bad"
    assert dl_rows[0].attempts == 3
    assert dl_rows[0].error_reason
    assert dead_log.attempts == 3
    assert bad_event.status is EventStatus.deadletter
    assert bad_event.attempts == 3
    assert good_log.result is TriggerResult.started


async def test_deadlettered_event_is_not_claimed_again(
    session_factory, catalog, trigger_config, event_factory
):
    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac3-noretry", max_attempts=3
    )
    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac3-noretry", payload=_malformed_payload()))
        await session.commit()
    await consumer.drain()

    async with session_factory() as session:
        before = (
            await session.execute(
                select(func.count()).select_from(TriggerLog).where(TriggerLog.event_id == "evt-ac3-noretry")
            )
        ).scalar_one()
        event = (
            await session.execute(select(SopDomainEvent).where(SopDomainEvent.event_id == "evt-ac3-noretry"))
        ).scalars().first()
        attempts_before = event.attempts

    again = await EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac3-noretry", max_attempts=3
    ).drain()

    async with session_factory() as session:
        after = (
            await session.execute(
                select(func.count()).select_from(TriggerLog).where(TriggerLog.event_id == "evt-ac3-noretry")
            )
        ).scalar_one()
        event = (
            await session.execute(select(SopDomainEvent).where(SopDomainEvent.event_id == "evt-ac3-noretry"))
        ).scalars().first()

    assert again.claimed == 0, "死信事件不得再被领取"
    assert before == after == 4, "3 条 failed + 1 条 deadletter"
    assert event.attempts == attempts_before == 3


async def test_third_attempt_success_does_not_deadletter(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    """反向用例：前两次失败、第三次成功 → started 且不进死信。"""

    from app.sop.events.consumer import EventConsumer

    state = {"fails": 0}
    real_starter = __import__("app.sop.events.instance_stub", fromlist=["start_instance"]).start_instance

    async def flaky_starter(session, **kwargs):
        if state["fails"] < 2:
            state["fails"] += 1
            raise RuntimeError("下游实例服务暂时不可用")
        return await real_starter(session, **kwargs)

    consumer = EventConsumer(
        session_factory,
        catalog=catalog,
        triggers=trigger_config,
        worker_id="ac3-flaky",
        max_attempts=3,
        starter=flaky_starter,
    )
    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac3-flaky", payload=gold_payload))
        await session.commit()

    await consumer.drain()

    async with session_factory() as session:
        logs = (
            await session.execute(
                select(TriggerLog)
                .where(TriggerLog.event_id == "evt-ac3-flaky")
                .order_by(TriggerLog.created_at, TriggerLog.attempts)
            )
        ).scalars().all()
        results = [row.result for row in logs]
        dead = (await session.execute(select(func.count()).select_from(SopDeadLetter))).scalar_one()
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()

    assert results.count(TriggerResult.failed) == 2
    assert results[-1] is TriggerResult.started
    assert logs[-1].attempts == 3
    assert logs[-1].instance_id is not None
    assert dead == 0
    assert instances == 1
