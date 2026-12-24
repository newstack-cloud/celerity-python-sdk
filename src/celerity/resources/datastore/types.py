"""Datastore abstract types and option dataclasses.

The portable contract every Celerity SDK implements for NoSQL data stores.

See https://celerityframework.io/docs/framework/applications/datastore-sdk-operations
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence


MAX_UPDATE_OPERATIONS = 10
"""The largest number of operations a single ``update_item`` may carry.

A Cosmos DB patch specification takes at most ten operations, so the contract
holds every store to that. A larger update is refused locally.
"""

MAX_ATOMIC_OPERATIONS = 100
"""The largest number of operations a single ``atomic_write`` may carry.

DynamoDB and Cosmos DB both stop at a hundred. PostgreSQL has no practical
ceiling and Firestore's is far higher, so holding every store to the lowest
limit is what makes a batch that works in development work wherever it is
deployed.
"""


@dataclass(frozen=True)
class ItemKey:
    """The key identifying one item.

    Values rather than attribute names: the key attributes are declared in the
    blueprint, so the store knows what they are called and the SDK is given only
    what to look up.
    """

    partition: str | int
    sort: str | int | None = None


@dataclass(frozen=True)
class Revision:
    """The version of an item, so that a write can require that nothing has
    changed the item since it was read.

    Opaque: what is in one belongs to the store that produced it. Revisions are
    not ordered and not comparable, and one is only ever handed back to the
    store it came from, for the item it was read from. Do not persist one, pass
    one between handlers, or use one obtained from a different data store.

    A default-constructed ``Revision()`` did not come from a read and is refused
    by ``if_unchanged``. Without that rule a variable that was never assigned
    would turn a concurrency check into no check at all, which is the one
    failure mode that would never be noticed.
    """

    value: str = ""
    known: bool = False

    @property
    def stored(self) -> bool:
        """Whether the item carried a revision at all, for a provider
        translating one into its store's own precondition."""
        return bool(self.value)


UNREVISIONED = Revision(known=True)
"""The revision of an item that carries none.

An item written before the application adopted a Celerity SDK, or by a data
script, a console edit or another service, has no stored revision. A read of one
returns this, and it is used like any other revision::

    result = await orders.get_item(key)
    result.item["status"] = "paid"
    await orders.put_item(key, result.item, if_unchanged=result.revision)

``if_unchanged`` with it requires that the item still carries no revision, so
read-modify-write is correct on items that predate revisions without any
migration or back-fill. Every write sets a revision, so an item passes through
this state at most once.
"""


def new_revision(value: str) -> Revision:
    """How a provider reports the revision it read off an item.

    The empty string means the item carried none, which is ``UNREVISIONED``.
    """
    return Revision(value=value, known=True)


@dataclass(frozen=True)
class ItemResult:
    """An item read from the data store, alongside the revision to write it
    back with."""

    item: dict[str, Any]
    revision: Revision


class RangeOperator(StrEnum):
    """Operators for sort-key range conditions in queries."""

    EQ = "eq"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"
    BETWEEN = "between"
    STARTS_WITH = "starts_with"


class ConditionOperator(StrEnum):
    """Operators for filter conditions and conditional writes.

    Every operator here is part of the portable contract. As a write
    precondition, all of them are evaluated by the store in a single request.
    As a query or scan *filter*, ``CONTAINS``, ``EXISTS`` and ``NOT_EXISTS``
    cannot be evaluated server-side by Firestore -- it has no substring query
    and indexes no entry for a missing field -- so the Firestore provider
    evaluates those three after reading. The same items are returned; more are
    read than returned.

    See https://celerityframework.io/docs/framework/applications/datastore-sdk-operations
    """

    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"
    BETWEEN = "between"
    STARTS_WITH = "starts_with"
    CONTAINS = "contains"
    EXISTS = "exists"
    NOT_EXISTS = "not_exists"


@dataclass(frozen=True)
class RangeCondition:
    """A condition on the sort key.

    It carries no field name, because the sort key belongs to the data store the
    way the partition key does.

    ``STARTS_WITH`` applies to string sort keys only; a prefix of a number has
    no meaning in sort order.
    """

    operator: RangeOperator
    value: Any
    value2: Any | None = None  # Only for BETWEEN


@dataclass(frozen=True)
class Condition:
    """A condition on an item's own fields.

    Used for query and scan filters, and for write preconditions, so an
    application learns one vocabulary.
    """

    field: str
    operator: ConditionOperator
    value: Any = None  # Not used for EXISTS or NOT_EXISTS
    value2: Any | None = None  # Only for BETWEEN


@dataclass(frozen=True)
class AndGroup:
    """A group of conditions combined with AND logic. All conditions must be true."""

    and_: Sequence[ConditionExpression]


@dataclass(frozen=True)
class OrGroup:
    """A group of conditions combined with OR logic. At least one must be true."""

    or_: Sequence[ConditionExpression]


type ConditionExpression = Condition | list[Condition] | AndGroup | OrGroup
"""One or more conditions combined with logical operators.

A single ``Condition``, a list of Conditions (implicit AND), or explicit
``AndGroup``/``OrGroup`` for compound logic with recursive nesting.
"""


@dataclass(frozen=True)
class Set:
    """Write a value at a path, creating the field if absent."""

    path: Sequence[str]
    value: Any


@dataclass(frozen=True)
class Remove:
    """Delete the field at a path."""

    path: Sequence[str]


@dataclass(frozen=True)
class Increment:
    """Add a number to the field at a path, atomically. Negative to decrement.

    Applied by the store, so two handlers incrementing the same field do not
    overwrite each other.
    """

    path: Sequence[str]
    by: int | float


type UpdateOperation = Set | Remove | Increment
"""One mutation applied by ``update_item``.

Paths address object fields, not array elements: Firestore cannot update, insert
or delete an array element by index. To replace or append to an array, read the
item and put it back with ``if_unchanged``.
"""


@dataclass(frozen=True)
class QueryParams:
    """Parameters for ``query``."""

    partition: str | int
    """The partition every matching item shares."""

    range_condition: RangeCondition | None = None
    """A range condition on the sort key, narrowing the query to part of the
    partition. This is what the store uses to read less, so prefer it over a
    filter where the data model allows."""

    filter_condition: ConditionExpression | None = None
    """Conditions on the items' own fields, applied by the store after the items
    are read, so this reduces what crosses the network and not what the query
    costs."""

    index_name: str | None = None
    """An index declared in the blueprint, queried instead of the base table."""

    projection: list[str] | None = None
    """The fields to return. ``None`` returns whole items. Key fields are always
    returned whether or not they are listed, since without them a returned item
    cannot be identified."""

    scan_forward: bool = True
    """Sort-key order, ascending by default. ``False`` reads a partition
    newest-first, which with a timestamp sort key is much cheaper than reading
    the partition through and reversing it."""

    limit: int | None = None
    """The largest page the store should return."""

    cursor: str | None = None
    """Where to resume, from a previous call."""


@dataclass(frozen=True)
class ScanParams:
    """Parameters for ``scan``.

    A scan takes no range condition, since there is no partition to narrow, and
    names no index: three of the stores the contract is written against have no
    index a query can name, and on PostgreSQL the planner chooses one.
    """

    filter_condition: ConditionExpression | None = None
    projection: list[str] | None = None
    limit: int | None = None
    cursor: str | None = None


@dataclass(frozen=True)
class PutOperation:
    """A put operation for ``batch_write_items``."""

    key: ItemKey
    item: dict[str, Any]


@dataclass(frozen=True)
class DeleteOperation:
    """A delete operation for ``batch_write_items``."""

    key: ItemKey


@dataclass(frozen=True)
class BatchGetResult:
    """The result of ``batch_get_items``."""

    items: list[ItemResult]
    unprocessed_keys: list[ItemKey] = field(default_factory=list)
    """Keys that could not be fetched, to retry with backoff.

    Permanently empty on stores that cannot partly fail. Do not read an empty
    list as confirmation that a store cannot.
    """


@dataclass(frozen=True)
class BatchWriteResult:
    """The result of ``batch_write_items``."""

    unprocessed_operations: list[PutOperation | DeleteOperation] = field(default_factory=list)
    """Operations that could not be applied, to retry with backoff.

    Permanently empty on stores that cannot partly fail.
    """


@dataclass(frozen=True)
class AtomicPut:
    """A put inside an ``atomic_write``.

    May carry ``if_unchanged`` but not an arbitrary condition: Cosmos DB would
    need the read its batch forbids.
    """

    key: ItemKey
    item: dict[str, Any]
    if_unchanged: Revision | None = None


@dataclass(frozen=True)
class AtomicUpdate:
    """An update inside an ``atomic_write``. May carry both preconditions."""

    key: ItemKey
    operations: Sequence[UpdateOperation]
    if_unchanged: Revision | None = None
    condition: ConditionExpression | None = None


@dataclass(frozen=True)
class AtomicDelete:
    """A delete inside an ``atomic_write``. May carry both preconditions."""

    key: ItemKey
    if_unchanged: Revision | None = None
    condition: ConditionExpression | None = None


type AtomicOperation = AtomicPut | AtomicUpdate | AtomicDelete
"""One operation in an ``atomic_write``."""


class ItemListing(ABC):
    """Async iterator over query and scan results, with cursor pagination.

    The cursor is opaque and must be treated as such. It is not a key: resuming
    a query on a secondary index needs the index's position and the table's
    together, which no single key can carry. Do not parse it, do not construct
    one, and do not persist one across a deployment that might change store or
    engine.
    """

    @abstractmethod
    def __aiter__(self) -> AsyncIterator[ItemResult]: ...

    @abstractmethod
    async def __anext__(self) -> ItemResult: ...

    @abstractmethod
    async def items(self) -> list[ItemResult]:
        """Fetch all remaining items into a list."""

    @abstractmethod
    def cursor(self) -> str | None:
        """Return the cursor for resuming pagination, or ``None`` if exhausted."""


class Datastore(ABC):
    """A logical container (table or collection) for items in a NoSQL store."""

    @abstractmethod
    async def get_item(self, key: ItemKey) -> ItemResult | None:
        """Retrieve an item by its key, or ``None`` if nothing is there.

        The result carries the item's revision alongside it, which is what makes
        read-modify-write one request per step. Pass it back as ``if_unchanged``
        on the write.
        """

    @abstractmethod
    async def put_item(
        self,
        key: ItemKey,
        item: dict[str, Any],
        *,
        if_unchanged: Revision | None = None,
        condition: ConditionExpression | None = None,
    ) -> Revision:
        """Store an item, replacing whatever was under the key.

        Returns the item's new revision, so that a sequence of writes needs no
        intervening read.
        """

    @abstractmethod
    async def delete_item(
        self,
        key: ItemKey,
        *,
        if_unchanged: Revision | None = None,
        condition: ConditionExpression | None = None,
    ) -> None:
        """Delete an item by its key. Idempotent: deleting a key that holds
        nothing does not raise."""

    @abstractmethod
    async def update_item(
        self,
        key: ItemKey,
        operations: Sequence[UpdateOperation],
        *,
        if_unchanged: Revision | None = None,
        condition: ConditionExpression | None = None,
    ) -> Revision:
        """Mutate named parts of an item that already exists, leaving the rest
        alone, and return the item's new revision.

        The item has to be there: an update of a key that holds nothing raises
        ``NotFoundError`` rather than creating it, so that the same code does not
        create a half-populated item on one store and report not-found on
        another. Use ``put_item`` to create.

        At most ``MAX_UPDATE_OPERATIONS`` operations, and paths address object
        fields rather than array elements.
        """

    @abstractmethod
    def query(self, params: QueryParams) -> ItemListing:
        """Read the items under one partition, a page at a time."""

    @abstractmethod
    def scan(self, params: ScanParams | None = None) -> ItemListing:
        """Read the whole data store, a page at a time.

        A scan reads every item; a query reads one partition. Reach for this
        only for genuinely whole-store work such as an export or a backfill.
        """

    @abstractmethod
    async def batch_get_items(self, keys: list[ItemKey]) -> BatchGetResult:
        """Retrieve many items by key, in as few requests as the store allows.

        Items come back in no particular order, and a key that holds nothing is
        simply absent rather than an error, so match items to keys by key and
        never by position.
        """

    @abstractmethod
    async def batch_write_items(
        self,
        operations: Sequence[PutOperation | DeleteOperation],
    ) -> BatchWriteResult:
        """Apply many puts and deletes, in as few requests as the store allows.

        **This is not atomic.** Some operations may succeed while others fail, on
        every store. When you need all-or-none, use ``atomic_write``.
        """

    @abstractmethod
    async def atomic_write(
        self,
        partition: str | int,
        operations: Sequence[AtomicOperation],
    ) -> None:
        """Apply every operation or none of them, within one partition.

        Each operation may carry its own preconditions. One that does not hold
        refuses the whole write with ``ConditionalCheckFailedError`` and nothing
        is applied.

        The partition is a parameter rather than something inferred from the
        operations, so that the one-partition rule cannot be broken by accident:
        Cosmos DB's batch is scoped to a single logical partition, and a write
        that spanned two would work on DynamoDB and be refused there.

        At most ``MAX_ATOMIC_OPERATIONS`` operations. Raises
        ``NotSupportedError`` on a store with no multi-item transactions.
        """


class DatastoreClient(ABC):
    """Top-level datastore client managing the provider connection.

    Resource name to provider-specific identifier mapping (e.g. DynamoDB
    table name) is resolved at construction time so ``datastore()`` takes
    only the logical resource name.
    """

    @abstractmethod
    def datastore(self, name: str) -> Datastore:
        """Get a datastore handle for a named resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying client session."""
