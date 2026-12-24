"""DynamoDB expression builder.

Converts condition dataclasses to DynamoDB expression syntax with
placeholder attribute names and values, avoiding reserved word conflicts.

Key conditions use ``#k``/``:k`` prefixed placeholders.
Filter conditions use ``#f``/``:f`` prefixed placeholders.
This prevents collisions when key and filter expressions are merged
into a single DynamoDB command.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

from celerity.resources.datastore.errors import DatastoreError
from celerity.resources.datastore.providers.dynamodb.revision import (
    REVISION_FIELD,
    revision_condition,
)
from celerity.resources.datastore.providers.dynamodb.schema import KeySchema, coerce
from celerity.resources.datastore.types import (
    AndGroup,
    Condition,
    ConditionExpression,
    ConditionOperator,
    Increment,
    OrGroup,
    RangeCondition,
    RangeOperator,
    Remove,
    Revision,
    Set,
    UpdateOperation,
)


@dataclass
class ExpressionResult:
    """Result of building a DynamoDB expression."""

    expression: str = ""
    attribute_names: dict[str, str] = field(default_factory=dict)
    attribute_values: dict[str, Any] = field(default_factory=dict)


_RANGE_OP_MAP: dict[RangeOperator, str] = {
    RangeOperator.EQ: "=",
    RangeOperator.LT: "<",
    RangeOperator.LE: "<=",
    RangeOperator.GT: ">",
    RangeOperator.GE: ">=",
}

_CONDITION_OP_MAP: dict[ConditionOperator, str] = {
    ConditionOperator.EQ: "=",
    ConditionOperator.NE: "<>",
    ConditionOperator.LT: "<",
    ConditionOperator.LE: "<=",
    ConditionOperator.GT: ">",
    ConditionOperator.GE: ">=",
}


def build_key_condition_expression(
    keys: KeySchema,
    partition: Any,
    range_condition: RangeCondition | None = None,
    table_name: str = "",
) -> ExpressionResult:
    """Build a KeyConditionExpression addressing part of a partition.

    The attribute names come from the table's own key schema rather than from
    the caller, and each value is sent as the type the table declared, since a
    sort key declared as a number and compared against a string is refused.

    Uses ``#k0``/``:k0`` indexed placeholders for the partition key and
    ``#k1``/``:k1`` for the sort key to avoid reserved word conflicts.
    """
    counter = 0
    pk_name = f"#k{counter}"
    pk_value = f":k{counter}"
    names: dict[str, str] = {pk_name: keys.partition.name}
    values: dict[str, Any] = {pk_value: coerce(partition, keys.partition.kind)}
    expression = f"{pk_name} = {pk_value}"
    counter += 1

    if range_condition is not None:
        if keys.sort is None:
            raise DatastoreError(
                f"The query narrows by sort value, and the key of table "
                f"{table_name!r} is {keys.partition.name!r} alone",
                resource=table_name,
            )
        sort = keys.sort
        sk_name = f"#k{counter}"
        names[sk_name] = sort.name

        op = range_condition.operator
        if op == RangeOperator.BETWEEN:
            lo_val = f":k{counter}a"
            hi_val = f":k{counter}b"
            values[lo_val] = coerce(range_condition.value, sort.kind)
            values[hi_val] = coerce(range_condition.value2, sort.kind)
            expression += f" AND {sk_name} BETWEEN {lo_val} AND {hi_val}"
        elif op == RangeOperator.STARTS_WITH:
            # A prefix of a number has no meaning in sort order, so this stays a
            # string whatever the key was declared as.
            sk_value = f":k{counter}"
            values[sk_value] = range_condition.value
            expression += f" AND begins_with({sk_name}, {sk_value})"
        else:
            sk_value = f":k{counter}"
            values[sk_value] = coerce(range_condition.value, sort.kind)
            dynamo_op = _RANGE_OP_MAP[op]
            expression += f" AND {sk_name} {dynamo_op} {sk_value}"

    return ExpressionResult(
        expression=expression,
        attribute_names=names,
        attribute_values=values,
    )


def build_filter_expression(
    conditions: ConditionExpression,
) -> ExpressionResult:
    """Build a FilterExpression (or ConditionExpression for writes).

    Supports single conditions, lists of conditions (implicit AND),
    and explicit ``AndGroup``/``OrGroup`` with recursive nesting.
    Uses ``#f``/``:f`` prefixed placeholders with an incrementing counter
    for unique names across arbitrarily deep expression trees.
    """
    names: dict[str, str] = {}
    values: dict[str, Any] = {}
    counter = [0]

    expression = _build_expression_node(conditions, names, values, counter, depth=0)
    return ExpressionResult(
        expression=expression,
        attribute_names=names,
        attribute_values=values,
    )


def merge_expressions(*results: ExpressionResult) -> ExpressionResult:
    """Merge multiple ExpressionResults with AND, combining name/value maps."""
    if not results:
        return ExpressionResult()
    if len(results) == 1:
        return results[0]

    expressions: list[str] = []
    names: dict[str, str] = {}
    values: dict[str, Any] = {}

    for result in results:
        if result.expression:
            expressions.append(result.expression)
        names.update(result.attribute_names)
        values.update(result.attribute_values)

    return ExpressionResult(
        expression=" AND ".join(expressions),
        attribute_names=names,
        attribute_values=values,
    )


def _build_expression_node(
    expr: ConditionExpression,
    names: dict[str, str],
    values: dict[str, Any],
    counter: list[int],
    depth: int,
) -> str:
    """Recursively build an expression string from a condition expression tree."""
    if isinstance(expr, list):
        return _build_group(expr, "AND", names, values, counter, depth)
    if isinstance(expr, OrGroup):
        return _build_group(expr.or_, "OR", names, values, counter, depth)
    if isinstance(expr, AndGroup):
        return _build_group(expr.and_, "AND", names, values, counter, depth)
    return _build_single_condition(expr, names, values, counter)


def _build_group(
    children: Sequence[ConditionExpression],
    operator: str,
    names: dict[str, str],
    values: dict[str, Any],
    counter: list[int],
    depth: int,
) -> str:
    """Build an AND/OR group with parenthesization rules.

    - Root-level groups (depth 0): no parentheses
    - Nested groups with multiple children: wrapped in ``(...)``
    - Single-child groups: unwrapped (simplified)
    """
    parts = [_build_expression_node(child, names, values, counter, depth + 1) for child in children]

    if len(parts) == 1:
        return parts[0]

    joined = f" {operator} ".join(parts)
    return f"({joined})" if depth > 0 else joined


def _build_single_condition(
    cond: Condition,
    names: dict[str, str],
    values: dict[str, Any],
    counter: list[int],
) -> str:
    """Build a single condition expression with indexed placeholders."""
    i = counter[0]
    attr_name = f"#f{i}"
    names[attr_name] = cond.field
    counter[0] += 1

    op = cond.operator

    if op == ConditionOperator.EXISTS:
        return f"attribute_exists({attr_name})"

    if op == ConditionOperator.NOT_EXISTS:
        return f"attribute_not_exists({attr_name})"

    if op == ConditionOperator.STARTS_WITH:
        val_key = f":f{i}"
        values[val_key] = cond.value
        return f"begins_with({attr_name}, {val_key})"

    if op == ConditionOperator.CONTAINS:
        val_key = f":f{i}"
        values[val_key] = cond.value
        return f"contains({attr_name}, {val_key})"

    if op == ConditionOperator.BETWEEN:
        lo_key = f":f{i}a"
        hi_key = f":f{i}b"
        values[lo_key] = cond.value
        values[hi_key] = cond.value2
        return f"{attr_name} BETWEEN {lo_key} AND {hi_key}"

    dynamo_op = _CONDITION_OP_MAP[op]
    val_key = f":f{i}"
    values[val_key] = cond.value
    return f"{attr_name} {dynamo_op} {val_key}"


def build_projection_expression(fields: list[str]) -> ExpressionResult:
    """The ProjectionExpression for a list of field names, as ``#p``
    placeholders so that a field named after a reserved word is addressable."""
    names: dict[str, str] = {}
    parts: list[str] = []
    for index, field_name in enumerate(fields):
        placeholder = f"#p{index}"
        names[placeholder] = field_name
        parts.append(placeholder)
    return ExpressionResult(expression=", ".join(parts), attribute_names=names)


def exists_condition(keys: KeySchema) -> ExpressionResult:
    """The condition that requires the item to be there, on the attribute the
    table keys on."""
    return ExpressionResult(
        expression="attribute_exists(#ex0)",
        attribute_names={"#ex0": keys.partition.name},
    )


def build_write_condition(
    if_unchanged: Revision | None = None,
    condition: ConditionExpression | None = None,
    extra: ExpressionResult | None = None,
) -> ExpressionResult | None:
    """The ConditionExpression a write is refused unless it holds.

    The caller's condition and ``if_unchanged`` combine with AND, because a
    write carrying both is applied only if both hold. ``extra`` is what the
    provider adds on its own account, such as the existence check every update
    carries.

    Returns ``None`` when there is nothing to check, which is what keeps an
    unconditional write free of an empty expression.
    """
    parts: list[ExpressionResult] = []
    if extra is not None:
        parts.append(extra)
    if condition is not None:
        parts.append(build_filter_expression(condition))
    if if_unchanged is not None:
        parts.append(revision_condition(if_unchanged))

    if not parts:
        return None

    names: dict[str, str] = {}
    values: dict[str, Any] = {}
    for part in parts:
        names.update(part.attribute_names)
        values.update(part.attribute_values)

    return ExpressionResult(
        expression=" AND ".join(f"({part.expression})" for part in parts),
        attribute_names=names,
        attribute_values=values,
    )


def build_update_expression(
    operations: Sequence[UpdateOperation],
    revision: str,
    table_name: str,
) -> ExpressionResult:
    """Build the UpdateExpression for a set of mutations, along with the
    revision the write stamps on the item.

    The revision is set here rather than by a separate write, so that an item
    mutated in place is revisioned exactly as one written whole is.

    Uses ``#u``/``:u`` prefixed placeholders.
    """
    names: dict[str, str] = {"#urev": REVISION_FIELD}
    values: dict[str, Any] = {":urev": revision}
    sets: list[str] = ["#urev = :urev"]
    removes: list[str] = []

    for index, operation in enumerate(operations):
        path = _build_path(operation.path, index, names, table_name)
        if isinstance(operation, Set):
            values[f":u{index}"] = operation.value
            sets.append(f"{path} = :u{index}")
        elif isinstance(operation, Remove):
            removes.append(path)
        elif isinstance(operation, Increment):
            # A field the item does not have counts as zero, which is what makes
            # this a counter rather than a read-then-add.
            values[f":u{index}"] = operation.by
            values[f":uz{index}"] = 0
            sets.append(f"{path} = if_not_exists({path}, :uz{index}) + :u{index}")
        else:
            raise DatastoreError(
                f"{operation!r} is not a change any of these stores makes",
                resource=table_name,
            )

    clauses = [f"SET {', '.join(sets)}"]
    if removes:
        clauses.append(f"REMOVE {', '.join(removes)}")

    return ExpressionResult(
        expression=" ".join(clauses),
        attribute_names=names,
        attribute_values=values,
    )


def _build_path(
    path: Sequence[str],
    index: int,
    names: dict[str, str],
    table_name: str,
) -> str:
    """Turn a path into the nested name DynamoDB addresses, one placeholder per
    segment so that a segment named after a reserved word is still addressable.

    An empty path or segment is refused rather than sent, since DynamoDB would
    answer a malformed expression and the caller would have to work out which of
    their paths produced it.
    """
    if not path:
        raise DatastoreError(
            f"An update operation on table {table_name!r} names no field",
            resource=table_name,
        )
    parts: list[str] = []
    for depth, segment in enumerate(path):
        if not segment:
            raise DatastoreError(
                f"An update path on table {table_name!r} has an empty segment",
                resource=table_name,
            )
        placeholder = f"#u{index}_{depth}"
        names[placeholder] = segment
        parts.append(placeholder)
    return ".".join(parts)
