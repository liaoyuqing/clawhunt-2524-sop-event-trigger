"""常驻消费者入口：反复领取并处理事件。

用法：
    python scripts/run_consumer.py --once          # 处理完当前积压就退出（运维/CI 用）
    python scripts/run_consumer.py                 # 常驻循环

环境变量：SOP_DATABASE_URL（以及可选的 SOP_DATABASE_SCHEMA / SOP_MAX_ATTEMPTS）
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from app.config import get_settings  # noqa: E402
from app.db import build_engine, build_sessionmaker  # noqa: E402
from app.sop.events.catalog import load_catalog, load_triggers  # noqa: E402
from app.sop.events.consumer import EventConsumer, consume_forever  # noqa: E402


async def _main(once: bool) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    engine = build_engine(settings)
    factory = build_sessionmaker(engine)
    catalog = load_catalog(settings.event_catalog_path)
    triggers = load_triggers(settings.trigger_config_path, catalog)
    consumer = EventConsumer(
        factory,
        catalog=catalog,
        triggers=triggers,
        worker_id=settings.worker_id,
        max_attempts=settings.max_attempts,
        batch_size=settings.batch_size,
    )
    try:
        if once:
            stats = await consumer.drain()
            print(json.dumps(stats.as_dict(), ensure_ascii=False))
        else:
            await consume_forever(consumer)
    finally:
        await engine.dispose()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="SOP 事件消费者")
    parser.add_argument("--once", action="store_true", help="处理完当前积压就退出")
    return asyncio.run(_main(parser.parse_args().once))


if __name__ == "__main__":
    raise SystemExit(main())
