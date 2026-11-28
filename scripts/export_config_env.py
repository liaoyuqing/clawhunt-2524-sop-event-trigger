"""把 config/ 下的样例配置打印成环境变量导出语句（本地开发用）。

运行中的服务只从环境变量读配置，这个脚本负责把仓库里的样例「搬进」环境变量：

    eval "$(python scripts/export_config_env.py --shell bash)"      # bash / zsh / MSYS
    python scripts/export_config_env.py --shell powershell         # PowerShell
    python scripts/export_config_env.py --shell cmd                # cmd.exe
    python scripts/export_config_env.py --json                     # 只打印 JSON 对象

生产环境由配置中心下发同样两个变量，不需要这个脚本，也不需要在容器里挂配置文件。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config_samples import sample_env  # noqa: E402


def _quote_posix(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def _quote_powershell(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def main() -> int:
    parser = argparse.ArgumentParser(description="把样例配置导出成环境变量语句")
    parser.add_argument("--shell", choices=["bash", "powershell", "cmd"], default="bash")
    parser.add_argument("--json", action="store_true", help="只打印两个变量的 JSON 对象")
    args = parser.parse_args()

    env = sample_env()
    if args.json:
        print(json.dumps(env, ensure_ascii=False, indent=2))
        return 0

    for key, value in env.items():
        if args.shell == "bash":
            print(f"export {key}={_quote_posix(value)}")
        elif args.shell == "powershell":
            print(f"$env:{key} = {_quote_powershell(value)}")
        else:
            print(f"set {key}={value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
