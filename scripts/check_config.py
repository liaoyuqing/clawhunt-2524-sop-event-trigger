"""配置自检：加载事件目录与触发配置，打印条目并校验六个运算符白名单。

用法：python scripts/check_config.py
不需要数据库，可在 CI 的静态检查阶段跑。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.config import BASE_DIR  # noqa: E402
from app.sop.events.catalog import load_catalog, load_triggers  # noqa: E402
from app.sop.events.evaluator import SUPPORTED_OPERATORS  # noqa: E402


def main() -> int:
    catalog = load_catalog(Path(BASE_DIR) / "config" / "events.yaml")
    triggers = load_triggers(Path(BASE_DIR) / "config" / "triggers.yaml", catalog)
    print(f"事件目录：{len(catalog.events)} 条，fingerprint={catalog.fingerprint}")
    for name in catalog.names():
        definition = catalog.events[name]
        print(f"  - {name}  object_type={definition.object_type}  required={list(definition.required_fields)}")
    print(f"触发配置：{len(triggers)} 条")
    for trigger in triggers.triggers:
        ops = sorted({c.op for c in trigger.conditions})
        print(f"  - {trigger.id}  event={trigger.event}  template={trigger.template_code}  ops={ops}")
    print(f"允许的运算符：{sorted(SUPPORTED_OPERATORS)}")
    used = {c.op for t in triggers.triggers for c in t.conditions}
    unknown = used - SUPPORTED_OPERATORS
    if unknown:
        print(f"错误：配置里出现了不支持的运算符 {sorted(unknown)}", file=sys.stderr)
        return 1
    print(json.dumps({"events": len(catalog.events), "triggers": len(triggers)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
