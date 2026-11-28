"""FastAPI 应用入口。

环境变量（全部必填项只有 SOP_DATABASE_URL 一个）：

    SOP_DATABASE_URL     postgresql+psycopg://<user>:<password>@<host>:<port>/<db>
    SOP_DATABASE_SCHEMA  可选，schema 名（测试用，生产留空走 public）
    SOP_EVENT_CATALOG_PATH / SOP_TRIGGER_CONFIG_PATH  可选，默认仓库内 config/*.yaml

启动：uvicorn app.main:app --reload
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from app.api.sop import router as sop_router
from app.config import get_settings
from app.db import build_engine, build_sessionmaker
from app.sop.events.catalog import load_catalog, load_triggers

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    app.state.settings = settings
    engine = build_engine(settings)
    app.state.engine = engine
    app.state.session_factory = build_sessionmaker(engine)
    app.state.catalog = load_catalog(settings.event_catalog_path)
    app.state.triggers = load_triggers(settings.trigger_config_path, app.state.catalog)
    logger.info(
        "启动完成：事件目录 %d 条，触发器 %d 条",
        len(app.state.catalog.events),
        len(app.state.triggers),
    )
    try:
        yield
    finally:
        await engine.dispose()


def create_app() -> FastAPI:
    app = FastAPI(
        title="SOP 事件触发服务",
        version="1.0.0",
        description="领域事件订阅、受限条件求值、幂等启动、重试与死信、触发日志查询",
        lifespan=lifespan,
    )
    app.include_router(sop_router)

    @app.get("/healthz", tags=["ops"])
    async def healthz(request: Request) -> dict[str, object]:
        return {
            "status": "ok",
            "events": len(request.app.state.catalog.events),
            "triggers": len(request.app.state.triggers),
        }

    return app


app = create_app()
