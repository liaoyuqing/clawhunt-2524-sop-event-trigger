"""GET /api/sop/trigger-logs：触发日志查询（运维排查用）。"""

from __future__ import annotations

import uuid
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.trigger_log import TriggerLog, TriggerResult
from app.schemas.trigger_log import TriggerLogList, TriggerLogPage, TriggerLogRead

router = APIRouter(prefix="/api/sop", tags=["sop"])


async def get_session(request: Request):
    factory = request.app.state.session_factory
    async with factory() as session:
        yield session


async def get_settings(request: Request):
    return request.app.state.settings


def _apply_filters(
    stmt: Select,
    *,
    result: list[str] | None,
    event_name: str | None,
    event_id: str | None,
    trigger_id: str | None,
    org_id: uuid.UUID | None,
    from_time: datetime | None,
    to_time: datetime | None,
) -> Select:
    if result:
        stmt = stmt.where(TriggerLog.result.in_(result))
    if event_name:
        stmt = stmt.where(TriggerLog.event_name == event_name)
    if event_id:
        stmt = stmt.where(TriggerLog.event_id == event_id)
    if trigger_id:
        stmt = stmt.where(TriggerLog.trigger_id == trigger_id)
    if org_id:
        stmt = stmt.where(TriggerLog.org_id == org_id)
    if from_time:
        stmt = stmt.where(TriggerLog.created_at >= from_time)
    if to_time:
        stmt = stmt.where(TriggerLog.created_at <= to_time)
    return stmt


VALID_RESULTS = {item.value for item in TriggerResult}


@router.get("/trigger-logs", response_model=TriggerLogList, summary="查询 SOP 触发日志")
async def list_trigger_logs(
    session: AsyncSession = Depends(get_session),
    settings=Depends(get_settings),
    result: list[str] | None = Query(None, description="按结果过滤，可重复传：started/skipped/failed/deadletter"),
    event_name: str | None = Query(None, description="事件名精确匹配"),
    event_id: str | None = Query(None, description="事件 id 精确匹配"),
    trigger_id: str | None = Query(None, description="触发器 id 精确匹配"),
    org_id: uuid.UUID | None = Query(None, description="组织 id"),
    from_time: datetime | None = Query(None, alias="from", description="created_at 下界（含等于）"),
    to_time: datetime | None = Query(None, alias="to", description="created_at 上界（含等于）"),
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int | None = Query(None, ge=1, description="每页条数"),
) -> TriggerLogList:
    size = page_size or settings.api_page_size_default
    if size > settings.api_page_size_max:
        raise HTTPException(status_code=422, detail=f"page_size 不得超过 {settings.api_page_size_max}")
    if from_time and to_time and from_time > to_time:
        raise HTTPException(status_code=422, detail="from 不能晚于 to")
    if result:
        unknown = [item for item in result if item not in VALID_RESULTS]
        if unknown:
            raise HTTPException(
                status_code=422,
                detail=f"不支持的 result 取值 {unknown}，可选 {sorted(VALID_RESULTS)}",
            )

    base = select(TriggerLog)
    base = _apply_filters(
        base,
        result=result,
        event_name=event_name,
        event_id=event_id,
        trigger_id=trigger_id,
        org_id=org_id,
        from_time=from_time,
        to_time=to_time,
    )
    total = (
        await session.execute(
            _apply_filters(
                select(func.count()).select_from(TriggerLog),
                result=result,
                event_name=event_name,
                event_id=event_id,
                trigger_id=trigger_id,
                org_id=org_id,
                from_time=from_time,
                to_time=to_time,
            )
        )
    ).scalar_one()
    stmt = (
        base.order_by(TriggerLog.created_at.desc(), TriggerLog.event_id)
        .offset((page - 1) * size)
        .limit(size)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return TriggerLogList(
        total=total,
        page=page,
        page_size=size,
        items=[TriggerLogRead.model_validate(row) for row in rows],
    )


@router.get("/trigger-logs/{event_id}", response_model=TriggerLogPage, summary="按事件 id 查看全部处理记录")
async def get_trigger_log(event_id: str, session: AsyncSession = Depends(get_session)) -> TriggerLogPage:
    rows = (
        await session.execute(
            select(TriggerLog)
            .where(TriggerLog.event_id == event_id)
            .order_by(TriggerLog.created_at, TriggerLog.attempts)
        )
    ).scalars().all()
    if not rows:
        raise HTTPException(status_code=404, detail=f"event_id {event_id} 没有触发记录")
    return TriggerLogPage(
        event_id=event_id,
        attempts=max(row.attempts for row in rows),
        items=[TriggerLogRead.model_validate(row) for row in rows],
    )
