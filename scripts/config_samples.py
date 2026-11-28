"""本地开发与测试用的样例配置加载（**只在开发期使用**）。

运行中的服务只认两个环境变量（见 app/sop/events/catalog.py）：

    SOP_EVENT_CATALOG_JSON / SOP_TRIGGER_CONFIG_JSON

仓库里 config/events.yaml、config/triggers.yaml 是**参考样例**，给本地起服务、跑测试、
CI 静态检查时用；本模块负责把样例读出来、转成上面两个环境变量的值。生产部署由配置
中心直接下发 JSON，不经过这里，也不需要容器里挂任何配置文件。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import yaml  # noqa: E402

SAMPLE_CATALOG = ROOT / "config" / "events.yaml"
SAMPLE_TRIGGERS = ROOT / "config" / "triggers.yaml"


def _load(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise SystemExit(f"样例配置顶层必须是映射：{path}")
    return data


def load_sample_config() -> tuple[dict[str, Any], dict[str, Any]]:
    """返回 (事件目录, 触发配置) 两份样例内容。"""

    return _load(SAMPLE_CATALOG), _load(SAMPLE_TRIGGERS)


def sample_env() -> dict[str, str]:
    """把样例转成可以直接塞进环境变量的两个值。"""

    catalog, triggers = load_sample_config()
    return {
        "SOP_EVENT_CATALOG_JSON": json.dumps(catalog, ensure_ascii=False),
        "SOP_TRIGGER_CONFIG_JSON": json.dumps(triggers, ensure_ascii=False),
    }
