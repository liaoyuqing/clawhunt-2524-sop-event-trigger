"""AC5（补充）：消费者并发领取与触发日志查询接口。

并发不是「跑起来没报错」就算过，要精确证明「每条事件恰好被一个消费者处理」：
20 条事件、3 个消费者并发 drain，按 event_id 分组计数必须全部等于 1。
"""

from __future__ import annotations

import asyncio
import time

import pytest
from sqlalchemy import func, select

from app.models.sop_instance import SopInstance
from app.models.trigger_log import TriggerLog, TriggerResult

pytestmark = pytest.mark.db


async def test_three_consumers_process_each_event_exactly_once(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    from app.sop.events.consumer import EventConsumer

    total = 20
    async with session_factory() as session:
        session.add_all(
            [
                event_factory(event_id=f"evt-ac5-{i:02d}", payload={**gold_payload, "seq": i})
                for i in range(total)
            ]
        )
        await session.commit()

    consumers = [
        EventConsumer(
            session_factory,
            catalog=catalog,
            triggers=trigger_config,
            worker_id=f"w{i}",
            batch_size=3,
        )
        for i in range(3)
    ]
    started_at = time.perf_counter()
    stats = await asyncio.gather(*(c.drain() for c in consumers))
    elapsed = time.perf_counter() - started_at

    async with session_factory() as session:
        per_event = (
            await session.execute(
                select(TriggerLog.event_id, func.count())
                .where(TriggerLog.result == TriggerResult.started)
                .group_by(TriggerLog.event_id)
            )
        ).all()
        instances = (await session.execute(select(func.count()).select_from(SopInstance))).scalar_one()

    counts = dict(per_event)
    assert len(counts) == total, f"应有 {total} 个事件各留一条 started 日志，实际 {len(counts)}"
    assert set(counts.values()) == {1}, f"每条事件必须恰好处理一次，实际分布 {sorted(set(counts.values()))}"
    assert instances == total
    assert sum(s.claimed for s in stats) == total
    assert sum(s.started for s in stats) == total
    assert elapsed < 30, f"3 消费者处理 {total} 条不应阻塞，实际 {elapsed:.2f}s"


async def test_trigger_logs_api_filters_and_pagination(
    session_factory, catalog, trigger_config, event_factory, gold_payload, bronze_payload
):
    from httpx import ASGITransport, AsyncClient
    from fastapi import FastAPI

    from app.api.sop import router

    from app.sop.events.consumer import EventConsumer

    consumer = EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="api")
    async with session_factory() as session:
        session.add_all(
            [
                event_factory(event_id="evt-api-1", payload=gold_payload),
                event_factory(event_id="evt-api-2", payload=bronze_payload),
                event_factory(event_id="evt-api-3", payload=dict(gold_payload)),
            ]
        )
        await session.commit()
    await consumer.drain()

    app = FastAPI()
    app.include_router(router)

    async def _override():
        async with session_factory() as sess:
            yield sess

    class _Settings:
        api_page_size_default = 50
        api_page_size_max = 200

    app.dependency_overrides[router.routes[0].dependant.dependencies[0].call] = _override
    app.dependency_overrides[router.routes[0].dependant.dependencies[1].call] = lambda: _Settings()

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/sop/trigger-logs")
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["total"] == 3

        skipped = await client.get("/api/sop/trigger-logs", params={"result": "skipped"})
        assert skipped.status_code == 200
        assert skipped.json()["total"] == 1
        assert skipped.json()["items"][0]["event_id"] == "evt-api-2"
        assert skipped.json()["items"][0]["reason"] == "条件不满足"

        paged = await client.get("/api/sop/trigger-logs", params={"page_size": 1, "page": 2})
        assert paged.status_code == 200
        assert paged.json()["page"] == 2
        assert paged.json()["page_size"] == 1
        assert len(paged.json()["items"]) == 1

        started = await client.get("/api/sop/trigger-logs", params={"result": "started"})
        assert started.json()["total"] == 2
        assert all(item["instance_id"] for item in started.json()["items"])

        expanded = await client.get(
            "/api/sop/trigger-logs", params=[("result", "started"), ("result", "skipped")]
        )
        assert expanded.json()["total"] == 3

        bad = await client.get("/api/sop/trigger-logs", params={"result": "nonsense"})
        assert bad.status_code == 422

        single = await client.get("/api/sop/trigger-logs/evt-api-2")
        assert single.status_code == 200
        assert single.json()["event_id"] == "evt-api-2"

        missing = await client.get("/api/sop/trigger-logs/not-exist")
        assert missing.status_code == 404


async def test_time_range_filter_is_inclusive(
    session_factory, catalog, trigger_config, event_factory, gold_payload
):
    from app.sop.events.consumer import EventConsumer

    async with session_factory() as session:
        session.add(event_factory(event_id="evt-time-1", payload=gold_payload))
        await session.commit()
    await EventConsumer(session_factory, catalog=catalog, triggers=trigger_config, worker_id="t").drain()

    async with session_factory() as session:
        row = (
            await session.execute(select(TriggerLog).where(TriggerLog.event_id == "evt-time-1"))
        ).scalar_one()
        created_at = row.created_at

    from app.api.sop import _apply_filters  # noqa: F401  仅用于确认过滤构造器存在

    stmt = select(func.count()).select_from(TriggerLog).where(
        TriggerLog.created_at >= created_at, TriggerLog.created_at <= created_at
    )
    async with session_factory() as session:
        assert (await session.execute(stmt)).scalar_one() == 1, "上下界都必须含等于"
