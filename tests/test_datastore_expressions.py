"""Tests for DynamoDB expression builder."""

from __future__ import annotations

import pytest

from celerity.resources.datastore.errors import DatastoreError
from celerity.resources.datastore.providers.dynamodb.expressions import (
    ExpressionResult,
    build_filter_expression,
    build_key_condition_expression,
    build_projection_expression,
    build_update_expression,
    build_write_condition,
    exists_condition,
    merge_expressions,
)
from celerity.resources.datastore.providers.dynamodb.schema import Attribute, KeySchema
from celerity.resources.datastore.types import (
    UNREVISIONED,
    AndGroup,
    Condition,
    ConditionOperator,
    Increment,
    OrGroup,
    RangeCondition,
    RangeOperator,
    Remove,
    Set,
    new_revision,
)

# The key attribute names come from the table rather than from the caller, so
# every case here reads against a schema the way the provider does.
USER_KEYS = KeySchema(partition=Attribute("userId"), sort=Attribute("sk"))
PK_KEYS = KeySchema(partition=Attribute("pk"), sort=Attribute("sk"))
NUMERIC_SORT = KeySchema(partition=Attribute("pk"), sort=Attribute("sk", "N"))
TITLE_KEYS = KeySchema(partition=Attribute("userId"), sort=Attribute("title"))


class TestBuildKeyConditionExpression:
    def test_key_only(self) -> None:
        result = build_key_condition_expression(USER_KEYS, "user-1")
        assert result.expression == "#k0 = :k0"
        assert result.attribute_names == {"#k0": "userId"}
        assert result.attribute_values == {":k0": "user-1"}

    def test_key_and_range_eq(self) -> None:
        result = build_key_condition_expression(
            USER_KEYS,
            "user-1",
            RangeCondition(RangeOperator.EQ, "profile"),
        )
        assert result.expression == "#k0 = :k0 AND #k1 = :k1"
        assert result.attribute_names == {"#k0": "userId", "#k1": "sk"}
        assert result.attribute_values == {":k0": "user-1", ":k1": "profile"}

    def test_key_and_range_lt(self) -> None:
        result = build_key_condition_expression(
            NUMERIC_SORT,
            "x",
            RangeCondition(RangeOperator.LT, 100),
        )
        assert "#k1 < :k1" in result.expression

    def test_key_and_range_le(self) -> None:
        result = build_key_condition_expression(
            NUMERIC_SORT,
            "x",
            RangeCondition(RangeOperator.LE, 100),
        )
        assert "#k1 <= :k1" in result.expression

    def test_key_and_range_gt(self) -> None:
        result = build_key_condition_expression(
            NUMERIC_SORT,
            "x",
            RangeCondition(RangeOperator.GT, 50),
        )
        assert "#k1 > :k1" in result.expression

    def test_key_and_range_ge(self) -> None:
        result = build_key_condition_expression(
            PK_KEYS,
            "x",
            RangeCondition(RangeOperator.GE, "2024-01"),
        )
        assert "#k1 >= :k1" in result.expression
        assert result.attribute_values[":k1"] == "2024-01"

    def test_key_and_range_between(self) -> None:
        result = build_key_condition_expression(
            USER_KEYS,
            "user-1",
            RangeCondition(RangeOperator.BETWEEN, "a", "z"),
        )
        assert result.expression == "#k0 = :k0 AND #k1 BETWEEN :k1a AND :k1b"
        assert result.attribute_values[":k1a"] == "a"
        assert result.attribute_values[":k1b"] == "z"

    def test_key_and_range_starts_with(self) -> None:
        result = build_key_condition_expression(
            TITLE_KEYS,
            "user-1",
            RangeCondition(RangeOperator.STARTS_WITH, "Hello"),
        )
        assert result.expression == "#k0 = :k0 AND begins_with(#k1, :k1)"
        assert result.attribute_names["#k1"] == "title"
        assert result.attribute_values[":k1"] == "Hello"


class TestBuildFilterExpression:
    """Tests for single-condition filter expressions."""

    def test_eq(self) -> None:
        result = build_filter_expression(Condition("status", ConditionOperator.EQ, "active"))
        assert result.expression == "#f0 = :f0"
        assert result.attribute_names == {"#f0": "status"}
        assert result.attribute_values == {":f0": "active"}

    def test_ne(self) -> None:
        result = build_filter_expression(Condition("status", ConditionOperator.NE, "deleted"))
        assert result.expression == "#f0 <> :f0"

    def test_lt(self) -> None:
        result = build_filter_expression(Condition("age", ConditionOperator.LT, 18))
        assert result.expression == "#f0 < :f0"
        assert result.attribute_values[":f0"] == 18

    def test_le(self) -> None:
        result = build_filter_expression(Condition("age", ConditionOperator.LE, 65))
        assert result.expression == "#f0 <= :f0"

    def test_gt(self) -> None:
        result = build_filter_expression(Condition("score", ConditionOperator.GT, 90))
        assert result.expression == "#f0 > :f0"

    def test_ge(self) -> None:
        result = build_filter_expression(Condition("score", ConditionOperator.GE, 50))
        assert result.expression == "#f0 >= :f0"

    def test_between(self) -> None:
        result = build_filter_expression(Condition("age", ConditionOperator.BETWEEN, 18, 65))
        assert result.expression == "#f0 BETWEEN :f0a AND :f0b"
        assert result.attribute_values[":f0a"] == 18
        assert result.attribute_values[":f0b"] == 65

    def test_starts_with(self) -> None:
        result = build_filter_expression(Condition("name", ConditionOperator.STARTS_WITH, "Jo"))
        assert result.expression == "begins_with(#f0, :f0)"

    def test_contains(self) -> None:
        result = build_filter_expression(Condition("tags", ConditionOperator.CONTAINS, "vip"))
        assert result.expression == "contains(#f0, :f0)"

    def test_exists(self) -> None:
        result = build_filter_expression(Condition("email", ConditionOperator.EXISTS))
        assert result.expression == "attribute_exists(#f0)"
        assert result.attribute_names == {"#f0": "email"}
        assert result.attribute_values == {}

    def test_not_exists(self) -> None:
        result = build_filter_expression(Condition("deleted_at", ConditionOperator.NOT_EXISTS))
        assert result.expression == "attribute_not_exists(#f0)"
        assert result.attribute_names == {"#f0": "deleted_at"}
        assert result.attribute_values == {}


class TestCompositeExpressions:
    """Tests for AND/OR composite condition expressions."""

    def test_list_implicit_and(self) -> None:
        result = build_filter_expression(
            [
                Condition("status", ConditionOperator.EQ, "active"),
                Condition("age", ConditionOperator.GT, 18),
            ]
        )
        assert result.expression == "#f0 = :f0 AND #f1 > :f1"
        assert result.attribute_names == {"#f0": "status", "#f1": "age"}
        assert result.attribute_values == {":f0": "active", ":f1": 18}

    def test_explicit_and_group(self) -> None:
        result = build_filter_expression(
            AndGroup(
                and_=[
                    Condition("status", ConditionOperator.EQ, "active"),
                    Condition("age", ConditionOperator.GT, 18),
                ]
            )
        )
        assert result.expression == "#f0 = :f0 AND #f1 > :f1"

    def test_or_group(self) -> None:
        result = build_filter_expression(
            OrGroup(
                or_=[
                    Condition("status", ConditionOperator.EQ, "active"),
                    Condition("status", ConditionOperator.EQ, "pending"),
                ]
            )
        )
        assert result.expression == "#f0 = :f0 OR #f1 = :f1"
        assert result.attribute_names == {"#f0": "status", "#f1": "status"}
        assert result.attribute_values == {":f0": "active", ":f1": "pending"}

    def test_nested_and_with_or(self) -> None:
        result = build_filter_expression(
            AndGroup(
                and_=[
                    Condition("age", ConditionOperator.GT, 18),
                    OrGroup(
                        or_=[
                            Condition("status", ConditionOperator.EQ, "active"),
                            Condition("status", ConditionOperator.EQ, "pending"),
                        ]
                    ),
                ]
            )
        )
        assert result.expression == "#f0 > :f0 AND (#f1 = :f1 OR #f2 = :f2)"

    def test_nested_or_with_and(self) -> None:
        result = build_filter_expression(
            OrGroup(
                or_=[
                    AndGroup(
                        and_=[
                            Condition("role", ConditionOperator.EQ, "admin"),
                            Condition("active", ConditionOperator.EQ, True),
                        ]
                    ),
                    Condition("superuser", ConditionOperator.EQ, True),
                ]
            )
        )
        assert result.expression == "(#f0 = :f0 AND #f1 = :f1) OR #f2 = :f2"

    def test_single_child_group_unwrapped(self) -> None:
        result = build_filter_expression(
            AndGroup(and_=[Condition("status", ConditionOperator.EQ, "active")])
        )
        assert result.expression == "#f0 = :f0"

    def test_single_child_or_group_unwrapped(self) -> None:
        result = build_filter_expression(OrGroup(or_=[Condition("x", ConditionOperator.EQ, 1)]))
        assert result.expression == "#f0 = :f0"

    def test_between_in_composite(self) -> None:
        result = build_filter_expression(
            [
                Condition("status", ConditionOperator.EQ, "active"),
                Condition("age", ConditionOperator.BETWEEN, 18, 65),
            ]
        )
        assert result.expression == "#f0 = :f0 AND #f1 BETWEEN :f1a AND :f1b"
        assert result.attribute_values == {":f0": "active", ":f1a": 18, ":f1b": 65}

    def test_exists_in_composite(self) -> None:
        result = build_filter_expression(
            [
                Condition("email", ConditionOperator.EXISTS),
                Condition("status", ConditionOperator.EQ, "active"),
            ]
        )
        assert result.expression == "attribute_exists(#f0) AND #f1 = :f1"
        assert result.attribute_names == {"#f0": "email", "#f1": "status"}
        assert ":f0" not in result.attribute_values

    def test_placeholder_uniqueness(self) -> None:
        result = build_filter_expression(
            [
                Condition("a", ConditionOperator.EQ, 1),
                Condition("b", ConditionOperator.EQ, 2),
                Condition("c", ConditionOperator.EQ, 3),
            ]
        )
        assert result.attribute_names == {"#f0": "a", "#f1": "b", "#f2": "c"}
        assert result.attribute_values == {":f0": 1, ":f1": 2, ":f2": 3}

    def test_deeply_nested(self) -> None:
        result = build_filter_expression(
            AndGroup(
                and_=[
                    Condition("a", ConditionOperator.EQ, 1),
                    OrGroup(
                        or_=[
                            Condition("b", ConditionOperator.EQ, 2),
                            AndGroup(
                                and_=[
                                    Condition("c", ConditionOperator.EQ, 3),
                                    Condition("d", ConditionOperator.EQ, 4),
                                ]
                            ),
                        ]
                    ),
                ]
            )
        )
        assert result.expression == "#f0 = :f0 AND (#f1 = :f1 OR (#f2 = :f2 AND #f3 = :f3))"


class TestMergeExpressions:
    def test_empty(self) -> None:
        result = merge_expressions()
        assert result.expression == ""

    def test_single(self) -> None:
        expr = ExpressionResult(
            expression="#k0 = :k0",
            attribute_names={"#k0": "userId"},
            attribute_values={":k0": "user-1"},
        )
        result = merge_expressions(expr)
        assert result is expr

    def test_two_expressions(self) -> None:
        a = ExpressionResult(
            expression="#k0 = :k0",
            attribute_names={"#k0": "userId"},
            attribute_values={":k0": "user-1"},
        )
        b = ExpressionResult(
            expression="#f0 = :f0",
            attribute_names={"#f0": "status"},
            attribute_values={":f0": "active"},
        )
        result = merge_expressions(a, b)
        assert result.expression == "#k0 = :k0 AND #f0 = :f0"
        assert result.attribute_names == {"#k0": "userId", "#f0": "status"}
        assert result.attribute_values == {":k0": "user-1", ":f0": "active"}


class TestKeyConditionAgainstTheSchema:
    def test_a_range_condition_on_a_key_with_no_sort_is_refused(self) -> None:
        # DynamoDB's own answer names the attribute rather than the mistake.
        with pytest.raises(DatastoreError):
            build_key_condition_expression(
                KeySchema(partition=Attribute("pk")),
                "x",
                RangeCondition(RangeOperator.EQ, "y"),
                "orders",
            )

    def test_a_key_value_is_sent_as_the_type_the_table_declared(self) -> None:
        result = build_key_condition_expression(
            KeySchema(partition=Attribute("accountId", "N")),
            "42",
        )
        assert result.attribute_values == {":k0": 42}

    def test_a_prefix_stays_a_string_whatever_the_key_was_declared_as(self) -> None:
        # A prefix of a number has no meaning in sort order.
        result = build_key_condition_expression(
            NUMERIC_SORT,
            "x",
            RangeCondition(RangeOperator.STARTS_WITH, "2024"),
        )
        assert result.attribute_values[":k1"] == "2024"


class TestBuildProjectionExpression:
    def test_every_field_goes_through_a_placeholder(self) -> None:
        # So that a field named after a reserved word is still addressable.
        result = build_projection_expression(["status", "size"])
        assert result.expression == "#p0, #p1"
        assert result.attribute_names == {"#p0": "status", "#p1": "size"}


class TestBuildWriteCondition:
    def test_absent_for_a_write_carrying_no_preconditions(self) -> None:
        assert build_write_condition() is None

    def test_requires_the_stored_revision(self) -> None:
        result = build_write_condition(if_unchanged=new_revision("r-1"))
        assert result is not None
        assert result.expression == "(#rev = :rev)"
        assert result.attribute_names == {"#rev": "_celerity_rev"}
        assert result.attribute_values == {":rev": "r-1"}

    def test_requires_the_absence_of_a_revision_for_unrevisioned(self) -> None:
        # Native on DynamoDB, which is what makes read-modify-write correct on
        # legacy items with no migration and no back-fill.
        result = build_write_condition(if_unchanged=UNREVISIONED)
        assert result is not None
        assert result.expression == "(attribute_not_exists(#rev))"
        assert result.attribute_values == {}

    def test_combines_a_condition_with_if_unchanged(self) -> None:
        result = build_write_condition(
            if_unchanged=new_revision("r-1"),
            condition=Condition("status", ConditionOperator.EQ, "paid"),
        )
        assert result is not None
        assert result.expression == "(#f0 = :f0) AND (#rev = :rev)"

    def test_puts_the_providers_own_precondition_first(self) -> None:
        result = build_write_condition(
            condition=Condition("status", ConditionOperator.EQ, "paid"),
            extra=exists_condition(KeySchema(partition=Attribute("pk"))),
        )
        assert result is not None
        assert result.expression == "(attribute_exists(#ex0)) AND (#f0 = :f0)"


class TestBuildUpdateExpression:
    def test_stamps_a_revision_alongside_the_mutations(self) -> None:
        result = build_update_expression([Set(["status"], "shipped")], "r-2", "orders")
        assert result.expression == "SET #urev = :urev, #u0_0 = :u0"
        assert result.attribute_values == {":urev": "r-2", ":u0": "shipped"}

    def test_treats_a_missing_field_as_zero_on_an_increment(self) -> None:
        # Which is what makes this a counter rather than a read-then-add.
        result = build_update_expression([Increment(["attempts"], -1)], "r-2", "orders")
        assert result.expression == ("SET #urev = :urev, #u0_0 = if_not_exists(#u0_0, :uz0) + :u0")
        assert result.attribute_values[":u0"] == -1
        assert result.attribute_values[":uz0"] == 0

    def test_puts_removals_in_their_own_clause(self) -> None:
        result = build_update_expression(
            [Set(["status"], "x"), Remove(["holdReason"])],
            "r-2",
            "orders",
        )
        assert result.expression == "SET #urev = :urev, #u0_0 = :u0 REMOVE #u1_0"

    def test_addresses_a_nested_field_one_placeholder_per_segment(self) -> None:
        result = build_update_expression([Set(["address", "city"], "Leeds")], "r-2", "orders")
        assert "#u0_0.#u0_1 = :u0" in result.expression
        assert result.attribute_names["#u0_0"] == "address"
        assert result.attribute_names["#u0_1"] == "city"

    def test_refuses_a_path_with_no_segments(self) -> None:
        with pytest.raises(DatastoreError):
            build_update_expression([Remove([])], "r-2", "orders")

    def test_refuses_an_empty_segment(self) -> None:
        with pytest.raises(DatastoreError):
            build_update_expression([Set(["address", ""], "x")], "r-2", "orders")
