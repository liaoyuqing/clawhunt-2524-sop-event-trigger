"""AC2：同一事件 id 投递两次只创建一个实例。

三层证据，缺一层都不算：

1. 顺序两次 → 实例 1 行、终态日志 1 行（不是 2 行，日志也没重复写）；
2. 实例启动函数被调用 1 次（spy），证明第二次根本没走到启动；
3. 并发两次 → 仍 1 行，且没有 IntegrityError 冒出来；
4. 反向用例：内容相同但 event_id 不同 → 必须起 2 个实例（证明幂等键是 event_id，不是内容哈希）。
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from sqlalchemy import func, select

from app.models.sop_instance import SopInstance
from app.models.trigger_log import TriggerLog, TriggerResult
from app.sop.events import triggers as triggers_module

pytestmark = pytest.mark.db


class _SpyStarter:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def __call__(self, session, *, trigger, event, object_ref, org_id, site_id):
        self.calls.append(event.event_id)
        return await _real_start(
            session,
            trigger=trigger,
            event=event,
            object_ref=object_ref,
            org_id=org_id,
            site_id=site_id,
        )


_real_start = None


@pytest.fixture(autouse=True)
def _capture_real_starter():
    global _real_start
    from app.sop.events.instance_stub import start_instance

    _real_start = start_instance
    yield


async def _run_consumer(session_factory, catalog, trigger_config, worker_id, starter=None):
    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(
        session_factory,
        catalog=catalog,
        triggers=trigger_config,
        worker_id=worker_id,
        starter=starter,
    )
    return await consumer.drain()


async def test_same_event_id_twice_creates_one_instance(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    spy = _SpyStarter()
    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac2-seq-1", payload=gold_payload))
        session.add(event_factory(event_id="evt-ac2-seq-1", payload=gold_payload))
        await session.commit()

    stats = await _run_consumer(session_factory, catalog, trigger_config, "ac2-seq", spy)
    assert stats.started + stats.duplicate >= 1

    async with session_factory() as session:
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()
        terminal = (
            await session.execute(
                select(func.count())
                .select_from(TriggerLog)
                .where(
                    TriggerLog.event_id == "evt-ac2-seq-1",
                    TriggerLog.result.in_([TriggerResult.started, TriggerResult.skipped]),
                )
            )
        ).scalar_one()
        all_logs = (
            await session.execute(
                select(func.count()).select_from(TriggerLog).where(TriggerLog.event_id == "evt-ac2-seq-1")
            )
        ).scalar_one()

    assert instances == 1
    assert terminal == 1
    assert all_logs == 1, "失败/重复不得额外写日志，终态日志必须只有 1 条"
    assert spy.calls == ["evt-ac2-seq-1"], f"启动函数应只被调用一次，实际 {spy.calls}"


async def test_sequential_redelivery_after_commit(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    """第一轮消费完成后再投一次（模拟上游补偿重投），仍不得起第二个实例。"""

    from app.sop.events.consumer import EventConsumer

    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac2-second-wave", payload=gold_payload))
        await session.commit()

    first = EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="w1")
    await first.drain()

    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac2-second-wave", payload=gold_payload))
        await session.commit()

    second = EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="w1")
    stats = await second.drain()

    async with session_factory() as session:
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()
        logs = (
            await session.execute(
                select(func.count()).select_from(TriggerLog).where(TriggerLog.event_id == "evt-ac2-second-wave")
            )
        ).scalar_one()

    assert stats.duplicate == 1
    assert instances == 1
    assert logs == 1


async def test_concurrent_redelivery_still_single_instance(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    """两个消费者同时处理同一 event_id：唯一约束吞掉重复，无 IntegrityError。"""

    from app.sop.events.consumer import EventConsumer

    async with session_factory() as session:
        session.add_all(
            [
                event_factory(event_id="evt-ac2-concurrent", payload=gold_payload),
                event_factory(event_id="evt-ac2-concurrent", payload=gold_payload),
            ]
        )
        await session.commit()

    c1 = EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="c1", batch_size=1)
    c2 = EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="c2", batch_size=1)

    results = await asyncio.gather(c1.drain(), c2.drain(), return_exceptions=True)
    for item in results:
        assert not isinstance(item, BaseException), f"并发处理不应抛异常：{item!r}"

    async with session_factory() as session:
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()
        terminal = (
            await session.execute(
                select(func.count())
                .select_from(TriggerLog)
                .where(
                    TriggerLog.event_id == "evt-ac2-concurrent",
                    TriggerLog.result.in_([TriggerResult.started, TriggerResult.skipped]),
                )
            )
        ).scalar_one()

    assert instances == 1
    assert terminal == 1


async def test_same_content_different_event_id_starts_two_instances(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    """反向用例：payload 完全相同、只有 event_id 不同 → 必须起 2 个实例。"""

    from app.sop.events.consumer import EventConsumer

    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac2-content-A", payload=gold_payload))
        session.add(event_factory(event_id="evt-ac2-content-B", payload=dict(gold_payload)))
        await session.commit()

    consumer = EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="ac2-rev")
    await consumer.drain()

    async with session_factory() as session:
        instances = (await session.execute(select(SopInstance))).scalars().all()

    assert len(instances) == 2
    assert {inst.source_event_id for inst in instances} == {"evt-ac2-content-A", "evt-ac2-content-B"}


async def test_duplicate_does_not_write_second_log_row(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    """把重复投递判定的返回值也断言掉：第二次是 duplicate，不是 started。"""

    from app.sop.events.consumer import EventConsumer

    async with session_factory() as session:
        session.add(event_factory(event_id="evt-ac2-dup-flag", payload=gold_payload))
        await session.commit()
    await EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="d1").drain()

    async with session_factory() as session:
        event = (
            await session.execute(
                select(triggers_module.SopDomainEvent).where(triggers_module.SopDomainEvent.event_id == "evt-ac2-dup-flag")
            )
        ).scalars().first()
        event.status = triggers_module.SopDomainEvent.status.type.enum_class.pending
        event.attempts = 0
        await session.commit()

    stats = await EventConsumer(
        session_factory, catalog=catalog, triggers=trigger_config, worker_id="d1"
    ).drain()
    assert stats.duplicate == 1
    assert stats.started == 0
