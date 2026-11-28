"""AC2：同一事件 id 投递两次只创建一个实例。

五层证据，缺一层都不算：

1. 收件层：同一 event_id 投两次，第二行进不来（ingested=False），表里只有 1 行
   —— 这是生产方重投时真正发生的事，先把它测住；
2. 消费层：已经处理过的事件被重新置回 pending 再消费，不起第二个实例（duplicate）；
3. 并发：两个消费者同时抢同一批，唯一约束吞掉重复，无 IntegrityError；
4. 实例启动函数只被调用 1 次（spy），证明第二次根本没走到启动；
5. 反向：内容相同但 event_id 不同 → 必须起 2 个实例（幂等键是 event_id，不是内容哈希）。
"""

from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import func, select

from app.models.domain_event import EventStatus, SopDomainEvent
from app.models.sop_instance import SopInstance
from app.models.trigger_log import TriggerLog, TriggerResult

pytestmark = pytest.mark.db


class _SpyStarter:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def __call__(self, session, *, trigger, event, object_ref, org_id, site_id):
        self.calls.append(event.event_id)
        return await start_instance(
            session,
            trigger=trigger,
            event=event,
            object_ref=object_ref,
            org_id=org_id,
            site_id=site_id,
        )


from app.sop.events.instance_stub import start_instance  # noqa: E402


def _consumer(session_factory, catalog, trigger_config, worker_id, starter=None, batch_size=10):
    from app.sop.events.consumer import EventConsumer

    return EventConsumer(
        session_factory,
        catalog=catalog,
        triggers=trigger_config,
        worker_id=worker_id,
        starter=starter,
        batch_size=batch_size,
    )


async def _counts(session_factory, event_id: str):
    async with session_factory() as session:
        rows = (
            await session.execute(
                select(func.count()).select_from(SopDomainEvent).where(SopDomainEvent.event_id == event_id)
            )
        ).scalar_one()
        instances = (
            await session.execute(
                select(func.count()).select_from(SopInstance).where(SopInstance.source_event_id == event_id)
            )
        ).scalar_one()
        logs = (
            await session.execute(
                select(func.count()).select_from(TriggerLog).where(TriggerLog.event_id == event_id)
            )
        ).scalar_one()
    return rows, instances, logs


async def test_same_event_id_twice_only_one_inbox_row(deliver, session_factory):
    """收件层：同 id 投两次只落一行，第二次明确返回 ingested=False。"""

    payload = {"membership": {"company_id": "c-0001", "level": "gold", "first_time": True}}
    first = await deliver(event_id="evt-ac2-inbox", payload=payload)
    second = await deliver(event_id="evt-ac2-inbox", payload=payload)

    assert first.ingested is True
    assert second.ingested is False, "重投必须被收件层唯一约束挡住"
    rows, instances, logs = await _counts(session_factory, "evt-ac2-inbox")
    assert rows == 1
    assert instances == 0 and logs == 0, "还没消费，实例与日志都应为 0"


async def test_same_event_id_twice_creates_one_instance(
    deliver, session_factory, catalog, trigger_config, gold_payload
):
    """同 id 投两次（走收件层）后消费：1 个实例、1 条终态日志、启动函数只调 1 次。"""

    spy = _SpyStarter()
    await deliver(event_id="evt-ac2-seq-1", payload=gold_payload)
    await deliver(event_id="evt-ac2-seq-1", payload=gold_payload)

    stats = await _consumer(session_factory, catalog, trigger_config, "ac2-seq", spy).drain()

    rows, instances, logs = await _counts(session_factory, "evt-ac2-seq-1")
    assert stats.claimed == 1, "收件层只留一行，消费者只该领取一次"
    assert stats.started == 1
    assert rows == 1
    assert instances == 1
    assert logs == 1, "终态日志只有 1 条（不是 2 条，日志也没重复写）"
    assert spy.calls == ["evt-ac2-seq-1"], f"启动函数应只被调用一次，实际 {spy.calls}"


async def test_rearmed_event_does_not_start_second_instance(
    deliver, session_factory, catalog, trigger_config, gold_payload
):
    """把已处理的事件手动置回 pending 再消费（模拟上游补偿重投）：判 duplicate，不起实例。"""

    await deliver(event_id="evt-ac2-rearm", payload=gold_payload)
    await _consumer(session_factory, catalog, trigger_config, "ac2-rearm").drain()

    async with session_factory() as session:
        event = (
            await session.execute(select(SopDomainEvent).where(SopDomainEvent.event_id == "evt-ac2-rearm"))
        ).scalar_one()
        event.status = EventStatus.pending
        event.attempts = 0
        await session.commit()

    stats = await _consumer(session_factory, catalog, trigger_config, "ac2-rearm").drain()

    _, instances, logs = await _counts(session_factory, "evt-ac2-rearm")
    assert stats.duplicate == 1, "第二次处理必须判重复"
    assert stats.started == 0
    assert instances == 1
    assert logs == 1


async def test_concurrent_delivery_and_consumers_single_instance(
    deliver, session_factory, catalog, trigger_config, gold_payload
):
    """并发投递 + 两个消费者同时抢：仍 1 行收件、1 个实例、无 IntegrityError。"""

    await asyncio.gather(
        deliver(event_id="evt-ac2-concurrent", payload=gold_payload),
        deliver(event_id="evt-ac2-concurrent", payload=gold_payload),
    )

    c1 = _consumer(session_factory, catalog, trigger_config, "c1", batch_size=1)
    c2 = _consumer(session_factory, catalog, trigger_config, "c2", batch_size=1)
    results = await asyncio.gather(c1.drain(), c2.drain(), return_exceptions=True)
    for item in results:
        assert not isinstance(item, BaseException), f"并发处理不应抛异常：{item!r}"

    rows, instances, logs = await _counts(session_factory, "evt-ac2-concurrent")
    assert rows == 1
    assert instances == 1
    assert logs == 1


async def test_same_content_different_event_id_starts_two_instances(
    deliver, session_factory, catalog, trigger_config, gold_payload
):
    """反向用例：payload 完全相同、只有 event_id 不同 → 必须起 2 个实例。"""

    await deliver(event_id="evt-ac2-content-A", payload=gold_payload)
    await deliver(event_id="evt-ac2-content-B", payload=dict(gold_payload))

    await _consumer(session_factory, catalog, trigger_config, "ac2-rev").drain()

    async with session_factory() as session:
        instances = (await session.execute(select(SopInstance))).scalars().all()

    assert len(instances) == 2
    assert {inst.source_event_id for inst in instances} == {"evt-ac2-content-A", "evt-ac2-content-B"}


async def test_terminal_log_is_single_row_and_reason_recorded(
    deliver, session_factory, catalog, trigger_config, gold_payload
):
    """终态日志只 1 行，且 started 带 instance_id、skipped 带 reason（口径断言）。"""

    await deliver(event_id="evt-ac2-terminal", payload=gold_payload)
    await _consumer(session_factory, catalog, trigger_config, "ac2-term").drain()

    async with session_factory() as session:
        row = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-ac2-terminal"))
        ).scalar_one()

    assert row.result == TriggerResult.started
    assert row.instance_id is not None
    assert row.reason == "条件满足"
    assert row.attempts == 1
    assert row.matched_condition is not None
