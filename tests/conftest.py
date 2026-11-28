"""测试夹具：在真实 PostgreSQL 上建一次性 schema，用完即删。

为什么必须真库：本单的两条关键判定（幂等靠 on conflict、并发靠 SKIP LOCKED）是
数据库语义，SQLite / 内存替身会把它们伪装成「通过」。

隔离策略：整个测试会话共用一个临时 schema，每个用例开始前 DELETE 全部业务表
（DELETE 只需行级锁；TRUNCATE 与建删 schema 都要 ACCESS EXCLUSIVE 锁，被任何残留
连接挡住就会整体挂住）。

残留连接处理：本套件所有连接都带 application_name=sop2524-test，启动时按这个名字
精确终止上一次被中断的运行留下的连接；同库里其他会话一律不碰。

环境变量：

    SOP_TEST_DATABASE_URL   postgresql+psycopg://<user>:<password>@<host>:<port>/<db>
                            测试只在这个库上建 schema sop_test_<随机>，结束后 DROP，
                            不碰库里的任何既有对象。

事件目录与触发配置：夹具把 config/ 下的样例塞进 SOP_EVENT_CATALOG_JSON /
SOP_TRIGGER_CONFIG_JSON 两个环境变量，走的正是运行期那条加载路径（只读环境变量）。
"""

from __future__ import annotations

import asyncio
import os
import sys
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import text

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

if sys.platform == "win32":  # psycopg 异步模式不支持 ProactorEventLoop
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.models import Base  # noqa: E402
from app.sop.events.catalog import load_catalog, load_triggers  # noqa: E402

TEST_DB_URL = os.environ.get("SOP_TEST_DATABASE_URL") or os.environ.get("SOP_DATABASE_URL")
APP_NAME = "sop2524-test"

DB_SKIP_REASON = (
    "需要设置 SOP_TEST_DATABASE_URL（postgresql+psycopg://...）：本单的幂等、并发领取、"
    "部分唯一索引都是数据库语义，必须真库验证；不设该变量时这些用例整体 skip，"
    "离线纯逻辑用例（tests/test_offline_logic.py）仍会照常运行"
)


def _require_db() -> str:
    if not TEST_DB_URL:
        pytest.skip(DB_SKIP_REASON)
    return TEST_DB_URL


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "db: 需要真实 PostgreSQL 的用例")


@pytest.fixture(scope="session", autouse=True)
def sample_config_env():
    """把 config/ 下的样例塞进两个环境变量：运行期只从环境变量读配置。"""

    from config_samples import sample_env

    os.environ.update(sample_env())
    return True


@pytest.fixture(scope="session")
def catalog():
    return load_catalog()


@pytest.fixture(scope="session")
def trigger_config(catalog):
    return load_triggers(catalog)


@pytest_asyncio.fixture(scope="session")
async def admin_engine():
    eng = create_async_engine(
        _require_db(),
        isolation_level="AUTOCOMMIT",
        connect_args={"application_name": APP_NAME + "-admin"},
    )
    try:
        yield eng
    finally:
        await eng.dispose()


async def _kill_own_stale_backends(conn) -> int:
    """只清理本测试套件自己遗留的连接（application_name 精确匹配）。"""

    rows = (
        await conn.execute(
            text(
                "select pid from pg_stat_activity "
                "where datname = current_database() and application_name = :app "
                "and pid <> pg_backend_pid()"
            ),
            {"app": APP_NAME},
        )
    ).scalars().all()
    for pid in rows:
        await conn.execute(text("select pg_terminate_backend(:pid)"), {"pid": pid})
    return len(rows)


@pytest_asyncio.fixture(scope="session")
async def schema(admin_engine) -> AsyncIterator[str]:
    """整个会话一个临时 schema，结束时 DROP（CASCADE）。"""

    name = "sop_test_" + uuid.uuid4().hex[:12]
    async with admin_engine.begin() as conn:
        killed = await _kill_own_stale_backends(conn)
        if killed:
            print("清理本套件残留连接 " + str(killed) + " 个")
        await conn.execute(text("create schema " + name))
    try:
        yield name
    finally:
        async with admin_engine.begin() as conn:
            # 收尾也要先清自己的连接：只要还有一条本套件的会话停在
            # idle in transaction（连接池复用时上一次事务还没收干净），
            # DROP SCHEMA CASCADE 要拿 ACCESS EXCLUSIVE 锁就会一直等下去，
            # 表现为「测试全 PASSED 但进程不退出」。
            await _kill_own_stale_backends(conn)
            await conn.execute(text("set lock_timeout = '20s'"))
            await conn.execute(text("drop schema if exists " + name + " cascade"))


@pytest_asyncio.fixture(scope="session")
async def engine(schema: str):
    eng = create_async_engine(
        _require_db(),
        connect_args={
            "options": "-csearch_path=" + schema + ",public",
            "application_name": APP_NAME,
        },
        pool_size=5,
        max_overflow=15,
    )
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield eng
    finally:
        await eng.dispose()


# 已建好的 session 工厂（会话级夹具创建后写进来）。
# 为什么用这个而不用 request.getfixturevalue("engine")：在 pytest-asyncio 里从
# 正在运行的会话级事件循环中惰性初始化另一个会话级异步夹具，会触发
# "Runner.run() cannot be called from a running event loop"——只有当整个套件按文件
# 顺序跑、engine 已被前一个用例创建时才不炸，单独跑某个文件就全 ERROR。
_STATE: dict[str, async_sessionmaker[AsyncSession] | None] = {"factory": None}


@pytest_asyncio.fixture(scope="session")
async def session_factory(engine) -> async_sessionmaker[AsyncSession]:
    factory = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    _STATE["factory"] = factory
    return factory


@pytest_asyncio.fixture(autouse=True)
async def _truncate(request):
    """数据库用例开跑前清空业务表，保证用例之间互不影响。

    只对标注了 db 的用例生效：离线纯逻辑用例不碰数据库，也不该被拖去建 schema。
    工厂还没建（本会话第一个数据库用例）时直接放行：那时表刚建出来，本来就是空的。
    """

    if "db" not in request.keywords:
        yield
        return
    factory = _STATE["factory"]
    if factory is None:
        yield
        return
    async with factory() as session:
        conn = await session.connection()
        await conn.execute(text("set local lock_timeout = 15000"))
        await conn.execute(text("delete from sop_trigger_log"))
        await conn.execute(text("delete from sop_instance"))
        await conn.execute(text("delete from sop_dead_letter"))
        await conn.execute(text("delete from sop_domain_event"))
        await session.commit()

    # 用 DELETE 而不是 TRUNCATE：TRUNCATE 要 ACCESS EXCLUSIVE 锁，会被同库里任何
    # 「读过这几张表且事务未结束」的会话挡住；DELETE 只取 ROW EXCLUSIVE，与并发读者
    # 不冲突，足够把用例之间隔开。
    yield


@pytest_asyncio.fixture
async def session(session_factory) -> AsyncIterator[AsyncSession]:
    async with session_factory() as sess:
        yield sess


@pytest.fixture
def org_id() -> uuid.UUID:
    return uuid.UUID("11111111-1111-4111-8111-111111111111")


@pytest.fixture
def site_id() -> uuid.UUID:
    return uuid.UUID("22222222-2222-4222-8222-222222222222")


def make_event(
    *,
    event_id: str,
    event_name: str = "membership.activated",
    payload: dict | None = None,
    org_id: uuid.UUID,
    site_id: uuid.UUID | None = None,
    status=None,
    attempts: int = 0,
):
    from app.models.domain_event import EventStatus, SopDomainEvent

    return SopDomainEvent(
        event_id=event_id,
        event_name=event_name,
        payload=payload if payload is not None else {},
        org_id=org_id,
        site_id=site_id,
        status=status or EventStatus.pending,
        attempts=attempts,
        occurred_at=datetime.now(timezone.utc),
    )


@pytest_asyncio.fixture
async def deliver(session_factory, org_id, site_id):
    """按生产方口径投递事件：走收件层 ingest_event（重投会被唯一约束吞掉）。

    用例里需要「同一 event_id 投两次」时用这个，而不是往表里塞两行——
    塞两行在真实链路上根本不会发生（收件层就挡掉了），测不到真正的幂等路径。
    """

    from app.sop.events.ingest import ingest_event

    async def _deliver(*, event_id: str, event_name: str = "membership.activated", payload: dict | None = None):
        async with session_factory() as session:
            async with session.begin():
                return await ingest_event(
                    session,
                    event_id=event_id,
                    event_name=event_name,
                    payload=payload or {},
                    org_id=org_id,
                    site_id=site_id,
                )

    return _deliver


@pytest.fixture
def event_factory(org_id, site_id):
    def _factory(**kwargs):
        kwargs.setdefault("org_id", org_id)
        kwargs.setdefault("site_id", site_id)
        return make_event(**kwargs)

    return _factory


@pytest.fixture
def gold_payload() -> dict:
    return {
        "membership": {"company_id": "c-0001", "level": "gold", "first_time": True},
        "actor": {"staff_id": "s-0100"},
    }


@pytest.fixture
def bronze_payload() -> dict:
    return {
        "membership": {"company_id": "c-0002", "level": "bronze", "first_time": True},
        "actor": {"staff_id": "s-0101"},
    }
