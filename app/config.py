"""运行期配置。所有连接串与配置只从环境变量读取，代码里不存任何凭据与默认值。"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """环境变量前缀 SOP_，未声明的环境变量忽略。"""

    model_config = SettingsConfigDict(env_prefix="SOP_", env_file=None, extra="ignore")

    # 必填：postgresql+psycopg://<user>:<password>@<host>:<port>/<db>
    database_url: str = Field(..., description="SQLAlchemy 2 异步连接串（psycopg3 驱动）")
    database_schema: str | None = Field(None, description="可选 schema，落库前置于 search_path")
    database_echo: bool = False
    pool_size: int = 5
    pool_max_overflow: int = 5

    # 事件目录与触发配置：整份 JSON 经环境变量下发，缺了就在启动时报错（无文件兜底）
    event_catalog_json: str = Field(
        ..., description="事件目录 JSON（环境变量 SOP_EVENT_CATALOG_JSON）"
    )
    trigger_config_json: str = Field(
        ..., description="触发配置 JSON（环境变量 SOP_TRIGGER_CONFIG_JSON）"
    )

    # 消费策略
    max_attempts: int = Field(3, ge=1, le=10, description="单事件最大处理次数，写满后进死信")
    batch_size: int = Field(10, ge=1, le=500)
    worker_id: str = "sop-consumer"
    lock_timeout_ms: int = Field(5000, ge=100)

    # 查询接口
    api_page_size_default: int = 50
    api_page_size_max: int = 200

    @property
    def connect_args(self) -> dict[str, object]:
        if self.database_schema:
            return {"options": f"-csearch_path={self.database_schema},public"}
        return {}


def get_settings() -> Settings:
    """每次调用重新读取环境变量，便于测试进程内切换 schema。"""
    return Settings()
