from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

MAX_CONDITION_DEPTH = 16

_COMPARISON_OPS: frozenset[str] = frozenset({"eq", "ne", "gt", "gte", "lt", "lte", "in"})
_UNARY_OPS: frozenset[str] = frozenset({"exists", "not"})
_LOGICAL_OPS: frozenset[str] = frozenset({"and", "or"})
_ALL_OPS: frozenset[str] = _COMPARISON_OPS | _UNARY_OPS | _LOGICAL_OPS

_MISSING = object()


class ConditionError(ValueError):
    """Raised when a workflow step condition expression is malformed."""


def _validate_path_ref(ref: str) -> None:
    if not ref.startswith("$.") or len(ref) <= 2:
        raise ConditionError(f"Invalid JSON path reference: {ref!r}")
    segments = ref[2:].split(".")
    for seg in segments:
        if not seg:
            raise ConditionError(f"Empty segment in JSON path reference: {ref!r}")
        if seg.startswith("_"):
            raise ConditionError(
                f"Path segments starting with '_' are forbidden in condition: {ref!r}"
            )


def _validate_operand(operand: Any, depth: int) -> None:
    if depth > MAX_CONDITION_DEPTH:
        raise ConditionError(f"Condition nesting exceeds maximum depth {MAX_CONDITION_DEPTH}")
    if isinstance(operand, str) and operand.startswith("$."):
        _validate_path_ref(operand)
        return
    if isinstance(operand, dict):
        # Literal dict operands are not condition operators unless nested inside logical ops.
        for key, value in operand.items():
            if not isinstance(key, str) or key.startswith("_"):
                raise ConditionError("Invalid dict key inside condition operand")
            _validate_operand(value, depth + 1)
    elif isinstance(operand, list):
        for item in operand:
            _validate_operand(item, depth + 1)


def _validate_node(expr: Any, depth: int) -> None:
    if depth > MAX_CONDITION_DEPTH:
        raise ConditionError(f"Condition nesting exceeds maximum depth {MAX_CONDITION_DEPTH}")
    if not isinstance(expr, dict) or len(expr) != 1:
        raise ConditionError("Condition node must be a dict with a single operator key")

    op, raw_args = next(iter(expr.items()))
    if not isinstance(op, str) or op not in _ALL_OPS:
        raise ConditionError(f"Unsupported condition operator: {op!r}")
    if not isinstance(raw_args, list):
        raise ConditionError(f"Operator {op!r} requires a list argument")

    if op in _COMPARISON_OPS:
        if len(raw_args) != 2:
            raise ConditionError(f"Comparison operator {op!r} requires exactly 2 arguments")
        _validate_operand(raw_args[0], depth + 1)
        _validate_operand(raw_args[1], depth + 1)
        return

    if op == "exists":
        if len(raw_args) != 1:
            raise ConditionError("Operator 'exists' requires exactly 1 argument")
        _validate_operand(raw_args[0], depth + 1)
        return

    if op == "not":
        if len(raw_args) != 1:
            raise ConditionError("Operator 'not' requires exactly 1 argument")
        _validate_node(raw_args[0], depth + 1)
        return

    # _LOGICAL_OPS ("and", "or")
    if len(raw_args) == 0:
        raise ConditionError(f"Logical operator {op!r} requires at least 1 sub-expression")
    for item in raw_args:
        _validate_node(item, depth + 1)


def validate_condition(expr: dict[str, Any]) -> None:
    """Validate a declarative JSON condition tree at submit time."""
    _validate_node(expr, depth=1)


def extract_condition_step_refs(expr: dict[str, Any] | None) -> set[str]:
    """Extract referenced root step keys from all `$.<step_key>...` paths in a condition."""
    refs: set[str] = set()
    if expr is None:
        return refs

    def _walk(node: Any) -> None:
        if isinstance(node, str) and node.startswith("$.") and len(node) > 2:
            root = node[2:].split(".", 1)[0]
            if root:
                refs.add(root)
        elif isinstance(node, list):
            for item in node:
                _walk(item)
        elif isinstance(node, dict):
            for value in node.values():
                _walk(value)

    _walk(expr)
    return refs


def _traverse_path(ref: str, context: Mapping[str, Any]) -> Any:
    if not ref.startswith("$.") or len(ref) <= 2:
        return _MISSING
    current: Any = context
    for seg in ref[2:].split("."):
        if not seg or seg.startswith("_"):
            return _MISSING
        if isinstance(current, Mapping):
            if seg not in current:
                return _MISSING
            current = current[seg]
        elif isinstance(current, (list, tuple)):
            if not seg.isdigit():
                return _MISSING
            idx = int(seg)
            if idx < 0 or idx >= len(current):
                return _MISSING
            current = current[idx]
        else:
            return _MISSING
    return current


def _resolve(operand: Any, context: Mapping[str, Any]) -> Any:
    if isinstance(operand, str) and operand.startswith("$."):
        return _traverse_path(operand, context)
    return operand


def _is_real_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val)


def _values_equal(lhs: Any, rhs: Any) -> bool:
    if lhs is _MISSING or rhs is _MISSING:
        return False
    if isinstance(lhs, bool) or isinstance(rhs, bool):
        return isinstance(lhs, bool) and isinstance(rhs, bool) and lhs == rhs
    if _is_real_number(lhs) and _is_real_number(rhs):
        return float(lhs) == float(rhs)
    return bool(lhs == rhs)


def _compare_order(op: str, lhs: Any, rhs: Any) -> bool:
    if lhs is _MISSING or rhs is _MISSING:
        return False
    if _is_real_number(lhs) and _is_real_number(rhs):
        a = float(lhs)
        b = float(rhs)
    elif isinstance(lhs, str) and isinstance(rhs, str):
        a_s, b_s = lhs, rhs
        if op == "gt":
            return a_s > b_s
        if op == "gte":
            return a_s >= b_s
        if op == "lt":
            return a_s < b_s
        return a_s <= b_s
    else:
        return False

    if op == "gt":
        return a > b
    if op == "gte":
        return a >= b
    if op == "lt":
        return a < b
    return a <= b


def _eval_node(expr: Any, context: Mapping[str, Any], depth: int) -> bool:
    if depth > MAX_CONDITION_DEPTH:
        raise ConditionError(f"Condition nesting exceeds maximum depth {MAX_CONDITION_DEPTH}")
    if not isinstance(expr, dict) or len(expr) != 1:
        raise ConditionError("Condition node must be a dict with a single operator key")

    op, raw_args = next(iter(expr.items()))
    if not isinstance(raw_args, list):
        raise ConditionError(f"Operator {op!r} requires a list argument")

    if op == "and":
        return all(_eval_node(item, context, depth + 1) for item in raw_args)
    if op == "or":
        return any(_eval_node(item, context, depth + 1) for item in raw_args)
    if op == "not":
        if len(raw_args) != 1:
            raise ConditionError("Operator 'not' requires exactly 1 argument")
        return not _eval_node(raw_args[0], context, depth + 1)
    if op == "exists":
        if len(raw_args) != 1:
            raise ConditionError("Operator 'exists' requires exactly 1 argument")
        val = _resolve(raw_args[0], context)
        return val is not _MISSING and val is not None

    if op in _COMPARISON_OPS:
        if len(raw_args) != 2:
            raise ConditionError(f"Comparison operator {op!r} requires exactly 2 arguments")
        lhs = _resolve(raw_args[0], context)
        rhs = _resolve(raw_args[1], context)
        if lhs is _MISSING or rhs is _MISSING:
            return False
        if op == "eq":
            return _values_equal(lhs, rhs)
        if op == "ne":
            return not _values_equal(lhs, rhs)
        if op == "in":
            if isinstance(rhs, str):
                return isinstance(lhs, str) and lhs in rhs
            if isinstance(rhs, (list, tuple, set, frozenset)):
                return any(_values_equal(lhs, item) for item in rhs)
            return False
        return _compare_order(op, lhs, rhs)

    raise ConditionError(f"Unsupported condition operator: {op!r}")


def evaluate_condition(expr: dict[str, Any] | None, context: Mapping[str, Any]) -> bool:
    """Evaluate a declarative JSON condition safely; `None` always evaluates to `True`."""
    if expr is None:
        return True
    return _eval_node(expr, context, depth=1)
