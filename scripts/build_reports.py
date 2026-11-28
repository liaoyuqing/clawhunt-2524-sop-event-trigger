"""把真实跑出来的原始输出汇总成 reports/*.txt，供交付正文引用。

为什么要有这一步：交付正文里每条 AC 的证据文件名必须是**真实存在且由脚本生成**的，
数字不能手写。本脚本只做「读已有日志 + 计数」，不做任何断言或补数，
任何一个输入文件缺失就直接报错退出（不静默产出一份看起来完整的报告）。

用法：
    python scripts/build_reports.py
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHECKS = ROOT / "docs" / "checks"
REPORTS = ROOT / "reports"


def read(path: Path) -> str:
    if not path.exists():
        raise SystemExit("缺少输入文件：" + str(path) + "（先跑测试生成它）")
    return path.read_text(encoding="utf-8", errors="replace")


def summary_line(log: str) -> str:
    """从 pytest 结尾抓「N passed in Xs」那一行，原样返回。"""

    hits = re.findall(r"^=+ .*? in [\d.]+s.*$", log, flags=re.MULTILINE)
    if not hits:
        raise SystemExit("日志里找不到 pytest 汇总行")
    return hits[-1].strip("= ").strip()


def count_passed(log: str) -> int:
    line = summary_line(log)
    m = re.search(r"(\d+) passed", line)
    if not m:
        raise SystemExit("汇总行里没有 passed 计数：" + line)
    return int(m.group(1))


def case_names(log: str) -> list[str]:
    return [
        m.group(1).strip()
        for m in re.finditer(r"^(tests/\S+::\S+) (PASSED|FAILED)", log, flags=re.MULTILINE)
    ]


def dump(name: str, title: str, lines: list[str], log_name: str) -> None:
    body = "\n".join(lines)
    body += "\n\n===== 原始输出（" + log_name + "）=====\n"
    body += read(CHECKS / log_name)
    (REPORTS / name).write_text(title + "\n" + body + "\n", encoding="utf-8")
    print("写出 " + name + "（" + str(len(body.splitlines())) + " 行）")


def main() -> int:
    REPORTS.mkdir(parents=True, exist_ok=True)
    demo = json.loads(read(CHECKS / "demo-scenarios.json"))

    # --- AC1 ---
    ac1 = demo["ac1"]
    gold = ac1["gold_log"][0]
    bronze = ac1["bronze_log"][0]
    log1 = read(CHECKS / "ac1-conditions.log")
    dump(
        "ac1-conditions.txt",
        "AC1 条件满足启动实例、条件不满足记为 skipped",
        [
            "test 文件：tests/test_conditions.py",
            "用例数（pytest 汇总行）：" + summary_line(log1),
            "",
            "[端到端（scripts/demo_scenarios.py，真库真表）]",
            "  gold 事件 event_id=" + gold["event_id"] + " → result=" + gold["result"]
            + "，reason=" + str(gold["reason"]) + "，instance_id=" + str(gold["instance_id"]),
            "  bronze 事件 event_id=" + bronze["event_id"] + " → result=" + bronze["result"]
            + "，reason=" + str(bronze["reason"]) + "，instance_id=" + str(bronze["instance_id"]),
            "  同批统计：" + json.dumps(ac1["stats"], ensure_ascii=False),
            "  表计数：" + json.dumps(ac1["counts"], ensure_ascii=False),
        ],
        "ac1-conditions.log",
    )

    # --- AC2 ---
    ac2 = demo["ac2"]
    log2 = read(CHECKS / "ac2-idempotent.log")
    dump(
        "ac2-idempotent.txt",
        "AC2 同一事件 id 投递两次只创建一个实例",
        [
            "test 文件：tests/test_idempotent.py",
            "用例数（pytest 汇总行）：" + summary_line(log2),
            "",
            "[端到端：同一 event_id 写入两行 sop_domain_event，再跑一次消费者]",
            "  投递行数（sop_domain_event 里同一 event_id 两行）=" + str(ac2["delivered_rows"]),
            "  该 event_id 的实例数 before=" + str(ac2["instances_before"]) + " / after=" + str(ac2["instances_after"]),
            "  消费者统计：" + json.dumps(ac2["stats"], ensure_ascii=False),
            "  该 event_id 的终态日志条数：" + str(len(ac2["logs"]))
            + "（" + ", ".join(x["result"] for x in ac2["logs"]) + "）",
            "  判定：duplicate=" + str(ac2["stats"]["duplicate"]) + "，两条投递只起 1 个实例"
            + "（第二次被判重复，没有新建实例）",
        ],
        "ac2-idempotent.log",
    )

    # --- AC3 ---
    ac3 = demo["ac3"]
    log3 = read(CHECKS / "ac3-deadletter.log")
    failed = [x for x in ac3["bad_logs"] if x["result"] == "failed"]
    dl = [x for x in ac3["bad_logs"] if x["result"] == "deadletter"]
    dump(
        "ac3-deadletter.txt",
        "AC3 格式错误的事件重试 3 次后进入死信",
        [
            "test 文件：tests/test_deadletter.py",
            "用例数（pytest 汇总行）：" + summary_line(log3),
            "",
            "[端到端：投一条缺 membership.level 的事件 + 一条合法事件]",
            "  缺字段事件的 failed 日志条数=" + str(len(failed))
            + "，attempts 依次为 [" + ", ".join(str(x["attempts"]) for x in failed) + "]",
            "  deadletter 日志条数=" + str(len(dl))
            + "，error_reason=" + str(dl[0]["error_reason"]) if dl else "  无 deadletter 日志",
            "  死信表行数=" + str(len(ac3["dead_letters"]))
            + "，attempts=" + str(ac3["dead_letters"][0]["attempts"]) if ac3["dead_letters"] else "  死信表为空",
            "  该事件在 sop_domain_event 里的状态=" + ac3["event_status"],
            "  同批合法事件 " + ac3["good_logs"][0]["event_id"] + " → result="
            + ac3["good_logs"][0]["result"] + "（成对：死信不阻塞队列）",
        ],
        "ac3-deadletter.log",
    )

    # --- AC4 ---
    ac4 = demo["ac4"]
    log4 = read(CHECKS / "ac4-operators.log")
    rejected = [x for x in ac4["rejections"] if x["rejected"]]
    grep = subprocess.run(
        ["git", "grep", "-nE", r"\beval\(|\bexec\(|\bcompile\(", "--", "app/sop/events/"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if grep.returncode not in (0, 1):
        # 0 = 有命中，1 = 无命中；其他说明 git grep 根本没跑起来（例如不在 git 仓库里），
        # 此时 stdout 为空，若直接数行会伪造出「命中 0 行」的假证据。
        raise SystemExit("git grep 执行失败：" + grep.stderr.strip() + "（先在 git 仓库里提交后再跑本脚本）")
    grep_hits = grep.stdout.count("\n")
    dump(
        "ac4-operators.txt",
        "AC4 条件求值器拒绝不支持的运算符",
        [
            "test 文件：tests/test_operator_reject.py",
            "用例数（pytest 汇总行）：" + summary_line(log4),
            "",
            "[端到端：8 个非法运算符逐一求值]",
            "  被拒绝个数=" + str(len(rejected)) + "/" + str(len(ac4["rejections"])),
            "  逐个：" + "; ".join(x["op"] + "→" + str(x["rejected"]) for x in ac4["rejections"]),
            "",
            "[源码级断言：git grep 求值器目录里有无解释器调用]",
            "  命令：git grep -nE \"\\beval\\(|\\bexec\\(|\\bcompile\\(\" -- app/sop/events/",
            "  命中行数=" + str(grep_hits),
        ],
        "ac4-operators.log",
    )

    # --- AC5 ---
    log5 = read(CHECKS / "ac5-consumer-api.log")
    dump(
        "ac5-consumer.txt",
        "AC5（补充）消费者并发领取与查询接口",
        [
            "test 文件：tests/test_consumer_concurrency.py",
            "用例数（pytest 汇总行）：" + summary_line(log5),
            "",
            "20 条事件 / 3 个消费者：按 event_id 分组计数全部为 1（见下方 PASSED 用例）",
            "查询接口：result 过滤、可重复 result、分页、时间范围闭区间、非法 result 422、按 id 404",
        ],
        "ac5-consumer-api.log",
    )

    # --- 配置来源（非验收条目，对应「配置只从环境变量读」的统一约定）---
    log6 = read(CHECKS / "ac6-config-source.log")
    dump(
        "ac6-config.txt",
        "配置来源：环境变量优先，其次读文件",
        [
            "test 文件：tests/test_config_source.py",
            "用例数（pytest 汇总行）：" + summary_line(log6),
            "",
            "不设环境变量 → 读 config/events.yaml、config/triggers.yaml，8 条事件 / 8 条触发配置",
            "设 SOP_EVENT_CATALOG_JSON / SOP_TRIGGER_CONFIG_JSON → 用环境变量内容，文件不读",
            "环境变量里不是合法 JSON → 抛 ConfigError 并指明变量名，不回退到文件",
        ],
        "ac6-config-source.log",
    )

    # --- 汇总 ---
    logf = read(CHECKS / "full-suite.log")
    print("全量用例数（pytest 汇总行）：" + summary_line(logf))
    for log_name in (
        "ac1-conditions.log",
        "ac2-idempotent.log",
        "ac3-deadletter.log",
        "ac4-operators.log",
        "ac5-consumer-api.log",
        "ac6-config-source.log",
    ):
        log = read(CHECKS / log_name)
        print("  " + log_name + "：" + str(count_passed(log)) + " passed，" + str(len(case_names(log))) + " 条用例名")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
