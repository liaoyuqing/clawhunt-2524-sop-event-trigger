"""受限条件求值器。

设计要点（与交付正文、README 一致）：

1. **只认六个运算符**：eq / ne / in / gte / lte / exists。运算符经白名单查表分派，
   查不到即抛 UnsupportedOperatorError —— 不存在任何「把表达式交给解释器」的路径，
   and / or / not / regex / contains / 空串一律拒绝。
2. **不使用 eval / exec / compile / ast.literal_eval**：求值是六个普通 Python 函数。
3. **空值口径统一**：字段路径任一环节缺失，或解析结果为 None，一律视为「无值」。
   - exists=true 只在「有非空值」时成立；exists=false 在缺失或 None 时成立。
   - eq/ne/in/gte/lte 遇到无值一律返回 False（不抛异常、不把 None 当 0 或空串），
     避免「空值碰巧匹配」。
4. **类型严格**：gte/lte 只在两侧同为数值或同为字符串时比较；bool 不参与数值比较
   （避免 True > 0 这种隐式行为）。类型不匹配抛 ConditionTypeError，由消费者记 failed。
5. **in 只接受字面量数组**（list/tuple/set）；右值指向事件字段的写法不支持，直接报错。
"""

from __future__ import annotations

import enum
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "UnsupportedOperatorError",
    "ConditionError",
    "ConditionTypeError",
    "Condition",
    "EvaluationOutcome",
    "SUPPORTED_OPERATORS",
    "evaluate_condition",
    "evaluate_all",
    "resolve_path",
    "validate_conditions",
    "parse_conditions",
]


class ConditionError(Exception):
    """条件本身不合法（结构错、字段缺失、类型不可比）。"""


class UnsupportedOperatorError(ConditionError):
    """运算符不在白名单内。"""


class ConditionTypeError(ConditionError):
    """两侧类型不可比较。"""


class Operator(str, enum.Enum):
    eq = "eq"
    ne = "ne"
    in_ = "in"
    gte = "gte"
    lte = "lte"
    exists = "exists"


SUPPORTED_OPERATORS: frozenset[str] = frozenset(op.value for op in Operator)  # 6 个

_MISSING = object()


@dataclass(frozen=True)
class Condition:
    """单条条件：field 为点分路径，op 为六运算符之一，value 为字面量。"""

    field: str
    op: str
    value: Any = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], index: int = 0) -> "Condition":
        if not isinstance(raw, Mapping):
            raise ConditionError(f"条件 #{index} 必须是对象，实际是 {type(raw).__name__}")
        for key in ("field", "op"):
            if key not in raw:
                raise ConditionError(f"条件 #{index} 缺少必填键 {key}")
        op = raw["op"]
        if not isinstance(op, str):
            raise ConditionError(f"条件 #{index} 的 op 必须是字符串，实际是 {type(op).__name__}")
        if op not in SUPPORTED_OPERATORS:
            raise UnsupportedOperatorError(
                f"条件 #{index} 使用了不支持的运算符 {op!r}；仅支持 {sorted(SUPPORTED_OPERATORS)}"
            )
        field_name = raw["field"]
        if not isinstance(field_name, str) or not field_name.strip():
            raise ConditionError(f"条件 #{index} 的 field 必须是非空字符串")
        if op == Operator.exists.value:
            value = raw.get("value", True)
            if not isinstance(value, bool):
                raise ConditionError(f"条件 #{index} 的 exists 取值必须是布尔值")
        else:
            if "value" not in raw:
                raise ConditionError(f"条件 #{index} 的运算符 {op} 需要 value")
            value = raw["value"]
        if op == Operator.in_.value and not isinstance(value, (list, tuple, set)):
            raise ConditionError(
                f"条件 #{index} 的 in 右值必须是字面量数组，实际是 {type(value).__name__}"
            )
        return cls(field=field_name, op=op, value=value)


@dataclass
class EvaluationOutcome:
    """一次条件集求值的结果，附带可写入日志的判定依据。"""

    matched: bool
    total: int
    matched_indexes: list[int] = field(default_factory=list)
    failed_index: int | None = None
    failed_reason: str | None = None
    detail: list[dict[str, Any]] = field(default_factory=list)

    def as_reason(self) -> str:
        if self.failed_reason:
            return self.failed_reason
        if self.matched:
            return "条件满足"
        return "条件不满足"


def resolve_path(context: Mapping[str, Any], path: str) -> tuple[bool, Any]:
    """按点分路径取值，返回 (是否取到非空值, 值)。

    支持字典逐层下钻与列表下标（如 items.0.sku）。任一层缺失即视为无值。
    """

    if not isinstance(context, Mapping):
        return False, None
    current: Any = context
    for part in path.split("."):
        if isinstance(current, Mapping):
            if part not in current:
                return False, None
            current = current[part]
        elif isinstance(current, Sequence) and not isinstance(current, (str, bytes, bytearray)):
            if not part.isdigit():
                return False, None
            idx = int(part)
            if idx < 0 or idx >= len(current):
                return False, None
            current = current[idx]
        else:
            return False, None
    if current is None:
        return False, None
    return True, current


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _format(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError):  # pragma: no cover - 不可序列化的异常值
        return repr(value)


def _ensure_comparable(left: Any, right: Any, op: str, field_name: str) -> None:
    if _is_number(left) and _is_number(right):
        return
    if isinstance(left, str) and isinstance(right, str):
        return
    raise ConditionTypeError(
        f"字段 {field_name} 的值 {_format(left)} 与右值 {_format(right)} 类型不可比较（{op}）"
    )


# --- 六个运算符各自一个纯函数，全部通过白名单查表分派 -------------------------


def _op_eq(left: Any, right: Any) -> bool:
    if _is_number(left) and _is_number(right):
        return float(left) == float(right)
    return type(left) is type(right) and left == right


def _op_ne(left: Any, right: Any) -> bool:
    return not _op_eq(left, right)


def _op_in(left: Any, right: Iterable[Any]) -> bool:
    return any(_op_eq(left, candidate) for candidate in right)


def _op_gte(left: Any, right: Any) -> bool:
    return left >= right


def _op_lte(left: Any, right: Any) -> bool:
    return left <= right


def _op_exists(left: Any, right: bool) -> bool:  # left 已保证非 None
    return right is True


_HANDLERS = {
    "eq": _op_eq,
    "ne": _op_ne,
    "in": _op_in,
    "gte": _op_gte,
    "lte": _op_lte,
    "exists": _op_exists,
}


def evaluate_condition(context: Mapping[str, Any], condition: Condition) -> bool:
    """对单条条件求值。不支持的运算符抛 UnsupportedOperatorError。"""

    handler = _HANDLERS.get(condition.op)
    if handler is None:
        raise UnsupportedOperatorError(
            f"不支持的运算符 {condition.op!r}；仅支持 {sorted(SUPPORTED_OPERATORS)}"
        )
    found, value = resolve_path(context, condition.field)

    if condition.op == Operator.exists.value:
        # exists 是唯一把「有无值」本身作为判定对象的运算符
        return found is bool(condition.value)

    if not found:
        return False
    if condition.op in ("gte", "lte"):
        _ensure_comparable(value, condition.value, condition.op, condition.field)
    if condition.op in ("eq", "ne") :
        if value is None or condition.value is None:  # 理论上前者已被 found 拦住
            return False
    return bool(handler(value, condition.value))


def evaluate_all(context: Mapping[str, Any], conditions: Sequence[Condition]) -> EvaluationOutcome:
    """按 AND 语义逐条求值，全部命中才算满足；空条件集视为满足。"""

    outcome = EvaluationOutcome(matched=True, total=len(conditions))
    for index, condition in enumerate(conditions):
        try:
            ok = evaluate_condition(context, condition)
        except ConditionError as exc:
            outcome.matched = False
            outcome.failed_index = index
            outcome.failed_reason = f"条件求值失败：{exc}"
            outcome.detail.append({"index": index, "field": condition.field, "op": condition.op, "ok": False,
                                   "error": str(exc)})
            return outcome
        outcome.detail.append({"index": index, "field": condition.field, "op": condition.op, "ok": ok})
        if ok:
            outcome.matched_indexes.append(index)
        else:
            outcome.matched = False
    return outcome


def parse_conditions(raw: Any) -> list[Condition]:
    """把配置里的 conditions 转成 Condition 列表，顺带做结构校验。"""

    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ConditionError(f"conditions 必须是数组，实际是 {type(raw).__name__}")
    return [Condition.from_mapping(item, index) for index, item in enumerate(raw)]


def validate_conditions(raw: Any) -> list[str]:
    """配置加载期自检：返回全部问题，空列表表示可用。"""

    problems: list[str] = []
    if raw is None:
        return problems
    if not isinstance(raw, list):
        return [f"conditions 必须是数组，实际是 {type(raw).__name__}"]
    for index, item in enumerate(raw):
        try:
            Condition.from_mapping(item, index)
        except ConditionError as exc:
            problems.append(str(exc))
    return problems
