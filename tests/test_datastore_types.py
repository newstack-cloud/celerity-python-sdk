"""Tests for datastore types, errors, and option dataclasses."""

from __future__ import annotations

import pytest

from celerity.resources.datastore.errors import (
    ConditionalCheckFailedError,
    DatastoreError,
    InvalidRevisionError,
    NotFoundError,
    NotSupportedError,
    TooManyOperationsError,
)
from celerity.resources.datastore.types import (
    UNREVISIONED,
    AndGroup,
    Condition,
    ConditionOperator,
    DeleteOperation,
    ItemKey,
    ItemResult,
    OrGroup,
    PutOperation,
    QueryParams,
    RangeCondition,
    RangeOperator,
    Revision,
    ScanParams,
    new_revision,
)


class TestDatastoreError:
    def test_message(self) -> None:
        err = DatastoreError("something broke")
        assert str(err) == "something broke"

    def test_resource_property(self) -> None:
        err = DatastoreError("fail", resource="orders")
        assert err.resource == "orders"

    def test_resource_defaults_none(self) -> None:
        err = DatastoreError("fail")
        assert err.resource is None

    def test_cause_chaining(self) -> None:
        original = ValueError("original")
        err = DatastoreError("wrapped", cause=original)
        assert err.__cause__ is original


class TestConditionalCheckFailedError:
    def test_is_datastore_error(self) -> None:
        err = ConditionalCheckFailedError("condition failed")
        assert isinstance(err, DatastoreError)

    def test_message(self) -> None:
        err = ConditionalCheckFailedError("nope")
        assert str(err) == "nope"


class TestNotFoundError:
    def test_is_datastore_error(self) -> None:
        assert isinstance(NotFoundError("gone"), DatastoreError)


class TestNotSupportedError:
    def test_names_the_store_and_the_capability(self) -> None:
        err = NotSupportedError("ScyllaDB Alternator", "atomic writes")
        assert err.store == "ScyllaDB Alternator"
        assert err.capability == "atomic writes"
        assert str(err) == "ScyllaDB Alternator does not support atomic writes"


class TestInvalidRevisionError:
    def test_says_what_to_pass_instead(self) -> None:
        err = InvalidRevisionError(resource="orders")
        assert "UNREVISIONED" in str(err)


class TestTooManyOperationsError:
    def test_reports_the_ceiling_and_what_was_given(self) -> None:
        err = TooManyOperationsError("update_item", 10, 11)
        assert err.limit == 10
        assert err.given == 11


class TestItemKey:
    def test_carries_values_rather_than_attribute_names(self) -> None:
        key = ItemKey(partition="user-1", sort="order-1")
        assert key.partition == "user-1"
        assert key.sort == "order-1"

    def test_a_key_with_no_sort_value(self) -> None:
        assert ItemKey(partition="user-1").sort is None


class TestRevision:
    def test_a_default_constructed_revision_did_not_come_from_a_read(self) -> None:
        # Refused by if_unchanged: a variable that was never assigned would
        # otherwise turn a concurrency check into no check at all.
        assert Revision().known is False

    def test_unrevisioned_is_a_real_revision_carrying_no_stored_value(self) -> None:
        assert UNREVISIONED.known is True
        assert UNREVISIONED.stored is False

    def test_a_revision_read_off_an_item_carries_its_value(self) -> None:
        revision = new_revision("r-1")
        assert revision.known is True
        assert revision.stored is True
        assert revision.value == "r-1"

    def test_a_provider_reporting_no_stored_value_is_unrevisioned(self) -> None:
        assert new_revision("") == UNREVISIONED


class TestItemResult:
    def test_carries_the_item_and_the_revision_to_write_it_back_with(self) -> None:
        result = ItemResult(item={"pk": "1"}, revision=new_revision("r-1"))
        assert result.item == {"pk": "1"}
        assert result.revision.value == "r-1"


class TestPutOperation:
    def test_construction(self) -> None:
        op = PutOperation(key=ItemKey("1"), item={"name": "test"})
        assert op.key == ItemKey("1")
        assert op.item == {"name": "test"}


class TestDeleteOperation:
    def test_construction(self) -> None:
        op = DeleteOperation(key=ItemKey("1"))
        assert op.key == ItemKey("1")


class TestRangeCondition:
    def test_each_operator(self) -> None:
        for op in RangeOperator:
            rc = RangeCondition(operator=op, value="a")
            assert rc.operator == op

    def test_between(self) -> None:
        rc = RangeCondition(operator=RangeOperator.BETWEEN, value="a", value2="z")
        assert rc.value2 == "z"

    def test_value2_defaults_none(self) -> None:
        rc = RangeCondition(operator=RangeOperator.EQ, value="x")
        assert rc.value2 is None


class TestCondition:
    def test_each_operator(self) -> None:
        for op in ConditionOperator:
            c = Condition(field="f", operator=op)
            assert c.operator == op

    def test_between(self) -> None:
        c = Condition(field="age", operator=ConditionOperator.BETWEEN, value=18, value2=65)
        assert c.value2 == 65

    def test_exists_no_value(self) -> None:
        c = Condition(field="email", operator=ConditionOperator.EXISTS)
        assert c.value is None


class TestAndGroup:
    def test_construction(self) -> None:
        conds = [
            Condition(field="a", operator=ConditionOperator.EQ, value=1),
            Condition(field="b", operator=ConditionOperator.EQ, value=2),
        ]
        group = AndGroup(and_=conds)
        assert len(group.and_) == 2

    def test_frozen(self) -> None:
        group = AndGroup(and_=[Condition(field="a", operator=ConditionOperator.EQ, value=1)])
        with pytest.raises(AttributeError):
            group.and_ = []  # type: ignore[misc]


class TestOrGroup:
    def test_construction(self) -> None:
        conds = [
            Condition(field="status", operator=ConditionOperator.EQ, value="a"),
            Condition(field="status", operator=ConditionOperator.EQ, value="b"),
        ]
        group = OrGroup(or_=conds)
        assert len(group.or_) == 2

    def test_frozen(self) -> None:
        group = OrGroup(or_=[Condition(field="x", operator=ConditionOperator.EQ, value=1)])
        with pytest.raises(AttributeError):
            group.or_ = []  # type: ignore[misc]

    def test_nested_groups(self) -> None:
        nested = AndGroup(
            and_=[
                Condition(field="a", operator=ConditionOperator.EQ, value=1),
                OrGroup(
                    or_=[
                        Condition(field="b", operator=ConditionOperator.EQ, value=2),
                        Condition(field="c", operator=ConditionOperator.EQ, value=3),
                    ]
                ),
            ]
        )
        assert isinstance(nested.and_[1], OrGroup)


class TestQueryParams:
    def test_minimal(self) -> None:
        qp = QueryParams(partition="user-1")
        assert qp.partition == "user-1"
        assert qp.range_condition is None
        assert qp.filter_condition is None
        assert qp.index_name is None
        assert qp.scan_forward is True
        assert qp.limit is None
        assert qp.cursor is None
        assert qp.projection is None

    def test_full(self) -> None:
        qp = QueryParams(
            partition="user-1",
            range_condition=RangeCondition(RangeOperator.GE, "2024"),
            filter_condition=Condition("status", ConditionOperator.EQ, "active"),
            index_name="gsi-status",
            scan_forward=False,
            limit=10,
            cursor="abc123",
            projection=["pk", "sk", "status"],
        )
        assert qp.index_name == "gsi-status"
        assert qp.scan_forward is False
        assert qp.limit == 10

    def test_carries_no_read_consistency_flag(self) -> None:
        # Four meanings for one flag across the target stores, so it is
        # deliberately not in the contract.
        assert not hasattr(QueryParams(partition="x"), "consistent_read")


class TestScanParamsAgainstTheContract:
    def test_names_no_index(self) -> None:
        # Three of the five stores have no index a query can name, and on
        # PostgreSQL the planner chooses one.
        assert not hasattr(ScanParams(), "index_name")

    def test_carries_no_read_consistency_flag(self) -> None:
        assert not hasattr(ScanParams(), "consistent_read")


class TestScanParams:
    def test_defaults(self) -> None:
        sp = ScanParams()
        assert sp.filter_condition is None
        assert sp.limit is None
        assert sp.cursor is None
        assert sp.projection is None

    def test_with_filter(self) -> None:
        sp = ScanParams(
            filter_condition=Condition("status", ConditionOperator.EQ, "active"),
            limit=50,
        )
        assert sp.limit == 50
