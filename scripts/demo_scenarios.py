"""端到端演示脚本：一次跑完四条验收场景，打印可核对的数字。

用途：给验收方一个「不装测试框架也能看到结果」的入口，输出同时写进 docs/checks/。
每个场景都在同一个临时 schema 里跑，最后打印 sop_trigger_log 的实际行，
数字全部由查询得出，不手工写。

用法：
    python scripts/demo_scenarios.py
环境变量：SOP_TEST_DATABASE_URL
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from sqlalchemy import text  # noqa: E402
from sqlalchemy.ext.asyncio import (  # noqa: E402
    async_sessionmaker,
    create_async_engine,
)

from app.models import Base  # noqa: E402
from app.models.domain_event import EventStatus, SopDomainEvent  # noqa: E402
from app.sop.events.catalog import load_catalog, load_triggers  # noqa: E402
from app.sop.events.consumer import EventConsumer  # noqa: E402

ORG = uuid.UUID("11111111-1111-4111-8111-111111111111")
SITE = uuid.UUID("22222222-2222-4222-8222-222222222222")
APP = "sop2524-demo"


def emit(event_id: str, event_name: str, payload: dict) -> SopDomainEvent:
    return SopDomainEvent(
        event_id=event_id,
        event_name=event_name,
        payload=payload,
        status=EventStatus.pending,
        org_id=ORG,
        site_id=SITE,
    )


async def table_counts(session) -> dict[str, int]:
    out = {}
    for table in ("sop_trigger_log", "sop_instance", "sop_dead_letter", "sop_domain_event"):
        out[table] = (await session.execute(text("select count(*) from " + table))).scalar_one()
    return out


async def dump_logs(session, event_id: str) -> list[dict]:
    rows = (
        await session.execute(
            text(
                "select event_id, event_name, trigger_id, result, reason, error_reason, "
                "attempts, instance_id, object_ref from sop_trigger_log "
                "where event_id = :e order by created_at, attempts"
            ),
            {"e": event_id},
        )
    ).mappings().all()
    return [
        {
            "event_id": row["event_id"],
            "trigger_id": row["trigger_id"],
            "result": row["result"],
            "reason": row["reason"],
            "error_reason": row["error_reason"],
            "attempts": row["attempts"],
            "instance_id": str(row["instance_id"]) if row["instance_id"] else None,
            "object_ref": row["object_ref"],
        }
        for row in rows
    ]


async def main() -> int:
    url = os.environ.get("SOP_TEST_DATABASE_URL") or os.environ.get("SOP_DATABASE_URL")
    if not url:
        print("需要设置 SOP_TEST_DATABASE_URL", file=sys.stderr)
        return 2
    schema = "sop_demo_" + uuid.uuid4().hex[:10]
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT", connect_args={"application_name": APP + "-admin"})
    async with admin.begin() as conn:
        await conn.execute(text("create schema " + schema))
    engine = create_async_engine(
        url,
        connect_args={"options": "-csearch_path=" + schema + ",public", "application_name": APP},
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    # 与运行期同一条加载路径：样例 → 环境变量 → load_catalog()（只读环境变量）
    from config_samples import sample_env

    os.environ.update(sample_env())
    catalog = load_catalog()
    triggers = load_triggers(catalog)
    report: dict[str, object] = {"schema": schema}
    try:
        # --- AC1：条件满足启动、不满足 skipped ---
        async with factory() as s:
            async with s.begin():
                s.add_all([
                    emit("demo-ac1-gold", "membership.activated",
                         {"membership": {"company_id": "c-0001", "level": "gold", "first_time": True}}),
                    emit("demo-ac1-bronze", "membership.activated",
                         {"membership": {"company_id": "c-0002", "level": "bronze", "first_time": True}}),
                ])
        stats = await EventConsumer(factory, catalog=catalog, triggers=triggers, worker_id="demo").drain()
        async with factory() as s:
            report["ac1"] = {
                "stats": stats.as_dict(),
                "counts": await table_counts(s),
                "gold_log": await dump_logs(s, "demo-ac1-gold"),
                "bronze_log": await dump_logs(s, "demo-ac1-bronze"),
            }

        # --- AC2：同一 event id 两次只起一个实例 ---
        # 走真实的收件层（ingest_event），而不是往表里硬塞两行：重投在写入那一刻就被
        # 唯一约束吞掉，这才是生产链路上真正发生的事。
        from app.sop.events.ingest import ingest_event

        payload = {"membership": {"company_id": "c-0003", "level": "platinum", "first_time": True}}
        async with factory() as s:
            async with s.begin():
                first = await ingest_event(
                    s, event_id="demo-ac2-dup", event_name="membership.activated",
                    payload=payload, org_id=ORG, site_id=SITE,
                )
        async with factory() as s:
            async with s.begin():
                second = await ingest_event(
                    s, event_id="demo-ac2-dup", event_name="membership.activated",
                    payload=payload, org_id=ORG, site_id=SITE,
                )
        # 只数「属于这个 event_id」的实例：前面 AC1 已经起过一个实例，
        # 用全表计数会把别的事件算进来，看起来像「投两次起了两个实例」。
        count_sql = text("select count(*) from sop_instance where source_event_id = 'demo-ac2-dup'")
        inbox_sql = text("select count(*) from sop_domain_event where event_id = 'demo-ac2-dup'")
        async with factory() as s:
            before = (await s.execute(count_sql)).scalar_one()
            inbox_rows = (await s.execute(inbox_sql)).scalar_one()
        stats2 = await EventConsumer(factory, catalog=catalog, triggers=triggers, worker_id="demo").drain()
        async with factory() as s:
            after = (await s.execute(count_sql)).scalar_one()

        # 再模拟一次上游补偿重投：把已处理的事件置回 pending 再消费，判 duplicate、不起实例。
        async with factory() as s:
            async with s.begin():
                await s.execute(
                    text(
                        "update sop_domain_event set status = 'pending', attempts = 0 "
                        "where event_id = 'demo-ac2-dup'"
                    )
                )
        stats2b = await EventConsumer(factory, catalog=catalog, triggers=triggers, worker_id="demo").drain()
        async with factory() as s:
            report["ac2"] = {
                "ingest_first": first.ingested,
                "ingest_second": second.ingested,
                "inbox_rows": inbox_rows,
                "stats": stats2.as_dict(),
                "stats_after_rearm": stats2b.as_dict(),
                "instances_before": before,
                "instances_after": after,
                "logs": await dump_logs(s, "demo-ac2-dup"),
            }

        # --- AC3：格式错误重试 3 次进死信 ---
        async with factory() as s:
            async with s.begin():
                s.add(emit("demo-ac3-bad", "membership.activated", {"membership": {"company_id": "c-0004"}}))
                s.add(emit("demo-ac3-good", "membership.activated",
                           {"membership": {"company_id": "c-0005", "level": "gold", "first_time": True}}))
        stats3 = await EventConsumer(
            factory, catalog=catalog, triggers=triggers, worker_id="demo", max_attempts=3
        ).drain()
        async with factory() as s:
            report["ac3"] = {
                "stats": stats3.as_dict(),
                "bad_logs": await dump_logs(s, "demo-ac3-bad"),
                "good_logs": await dump_logs(s, "demo-ac3-good"),
                "dead_letters": [
                    dict(row)
                    for row in (
                        await s.execute(text("select event_id, attempts, error_reason from sop_dead_letter"))
                    ).mappings().all()
                ],
                "event_status": (
                    await s.execute(text("select status from sop_domain_event where event_id = 'demo-ac3-bad'"))
                ).scalar_one(),
            }

        # --- AC4：不支持的运算符被拒 ---
        from app.sop.events.evaluator import Condition, UnsupportedOperatorError, evaluate_condition

        rejections = []
        for bad in ["regex", "and", "or", "not", "contains", "", "SQL", "eval"]:
            try:
                evaluate_condition({"membership": {"level": "gold"}},
                                   Condition(field="membership.level", op=bad, value="gold"))
                rejections.append({"op": bad, "rejected": False})
            except UnsupportedOperatorError as exc:
                rejections.append({"op": bad, "rejected": True, "error": str(exc)})
        report["ac4"] = {"rejections": rejections}

        # --- 汇总 ---
        async with factory() as s:
            report["total"] = await table_counts(s)
        print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    finally:
        await engine.dispose()
        async with admin.begin() as conn:
            await conn.execute(text("drop schema if exists " + schema + " cascade"))
        await admin.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
