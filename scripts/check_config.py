"""配置自检：把 config/ 下的样例导出成环境变量，再走生产同一条加载路径校验。

用法：python scripts/check_config.py
不需要数据库，可在 CI 的静态检查阶段跑。它做的事就是运行中的服务启动时做的事：
把配置塞进 SOP_EVENT_CATALOG_JSON / SOP_TRIGGER_CONFIG_JSON 两个环境变量，再调
load_catalog() / load_triggers()——两者都只从环境变量读，没有任何文件兜底。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from config_samples import sample_env  # noqa: E402

from app.sop.events.catalog import load_catalog, load_triggers  # noqa: E402
from app.sop.events.evaluator import SUPPORTED_OPERATORS  # noqa: E402


def main() -> int:
    # 样例 → 环境变量（与生产部署时配置中心注入的两个变量完全相同）
    os.environ.update(sample_env())
    catalog = load_catalog()
    triggers = load_triggers(catalog)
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
