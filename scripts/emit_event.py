"""事件桩：往 sop_domain_event 投一条领域事件（替代真实 outbox 生产方）。

用法：
    python scripts/emit_event.py --event membership.activated \
        --event-id evt-demo-0001 \
        --payload '{"membership": {"company_id": "c-0001", "level": "gold", "first_time": true}}'

环境变量：SOP_DATABASE_URL
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # noqa: E402

from app.sop.events.ingest import ingest_event  # noqa: E402


async def _emit(args: argparse.Namespace) -> int:
    url = os.environ.get("SOP_DATABASE_URL")
    if not url:
        print("错误：需要设置环境变量 SOP_DATABASE_URL", file=sys.stderr)
        return 2
    payload = json.loads(args.payload) if args.payload else {}
    org_id = uuid.UUID(args.org_id) if args.org_id else uuid.uuid4()
    site_id = uuid.UUID(args.site_id) if args.site_id else None

    engine = create_async_engine(url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            async with session.begin():
                # 统一走收件层：重复投递在这里就被唯一约束吞掉，返回 ingested=False，
                # 既不报错也不产生第二行（与真实 outbox 生产方同一入口）。
                result = await ingest_event(
                    session,
                    event_id=args.event_id,
                    event_name=args.event,
                    payload=payload,
                    org_id=org_id,
                    site_id=site_id,
                )
        print(
            json.dumps(
                {
                    "id": str(result.row_id) if result.row_id else None,
                    "event_id": args.event_id,
                    "event_name": args.event,
                    "org_id": str(org_id),
                    "ingested": result.ingested,
                    "note": None if result.ingested else "该 event_id 之前已收过，未重复落库",
                },
                ensure_ascii=False,
            )
        )
    finally:
        await engine.dispose()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="投递一条领域事件到事件收件表")
    parser.add_argument("--event", required=True, help="事件名，如 membership.activated")
    parser.add_argument("--event-id", required=True, help="事件 id（幂等键，由生产方生成）")
    parser.add_argument("--payload", default="{}", help="JSON 字符串")
    parser.add_argument("--org-id", default=None)
    parser.add_argument("--site-id", default=None)
    return asyncio.run(_emit(parser.parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
