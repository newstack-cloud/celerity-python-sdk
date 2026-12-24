"""The key schema of a DynamoDB table, read once with DescribeTable.

The whole of what this provider needs DescribeTable for. A handler addresses an
item by partition and sort value, the two things every document store has;
turning those into a DynamoDB key needs the attribute names, and turning a value
into an attribute needs the declared type, since a key attribute declared as a
number and sent as a string is refused.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from celerity.resources.datastore.errors import DatastoreError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from types_aiobotocore_dynamodb.client import DynamoDBClient


@dataclass(frozen=True)
class Attribute:
    """A key attribute: what the table calls it, and what type it holds."""

    name: str
    kind: str = "S"


@dataclass(frozen=True)
class KeySchema:
    """The partition attribute, and the sort attribute of a composite key."""

    partition: Attribute
    sort: Attribute | None = None


@dataclass(frozen=True)
class TableSchema:
    """What a table calls its keys, and the same for each of its indexes."""

    table: KeySchema
    indexes: dict[str, KeySchema] = field(default_factory=dict)

    def keys_for(self, table_name: str, index_name: str | None = None) -> KeySchema:
        """The key schema a call reads against: the table's own, or an index's."""
        if not index_name:
            return self.table
        index = self.indexes.get(index_name)
        if index is None:
            raise DatastoreError(
                f"Table {table_name!r} has no index named {index_name!r}",
                resource=table_name,
            )
        return index


class SchemaCache:
    """Reads a table's key schema once and hands the same one to every later call.

    Guarded by a lock rather than simply memoised, so that concurrent first
    calls share one request instead of racing to make their own.
    """

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[DynamoDBClient]],
        table_name: str,
    ) -> None:
        self._client_provider = client_provider
        self._table_name = table_name
        self._schema: TableSchema | None = None
        self._lock = asyncio.Lock()

    async def schema(self) -> TableSchema:
        if self._schema is not None:
            return self._schema
        async with self._lock:
            if self._schema is None:
                self._schema = await self._describe()
            return self._schema

    async def _describe(self) -> TableSchema:
        client = await self._client_provider()
        try:
            response = await client.describe_table(TableName=self._table_name)
        except Exception as exc:
            # Not cached: the table may not exist yet when a handler first runs,
            # and a later call should ask again.
            raise DatastoreError(
                f"Failed to read the key schema of table {self._table_name!r}: {exc}",
                resource=self._table_name,
                cause=exc,
            ) from exc
        return schema_of(dict(response.get("Table", {})))


def schema_of(table: dict[str, Any]) -> TableSchema:
    """Build a schema from a DescribeTable response."""
    # Declared once for the whole table and referred to by name from every
    # index, so the types are collected first.
    kinds = {
        definition["AttributeName"]: definition["AttributeType"]
        for definition in table.get("AttributeDefinitions", [])
    }

    indexes: dict[str, KeySchema] = {}
    for index in [
        *table.get("GlobalSecondaryIndexes", []),
        *table.get("LocalSecondaryIndexes", []),
    ]:
        indexes[index["IndexName"]] = _key_schema_of(index.get("KeySchema", []), kinds)

    return TableSchema(
        table=_key_schema_of(table.get("KeySchema", []), kinds),
        indexes=indexes,
    )


def _key_schema_of(
    elements: list[dict[str, Any]],
    kinds: dict[str, str],
) -> KeySchema:
    partition = Attribute(name="")
    sort: Attribute | None = None
    for element in elements:
        name = element["AttributeName"]
        attribute = Attribute(name=name, kind=kinds.get(name, "S"))
        if element["KeyType"] == "HASH":
            partition = attribute
        else:
            sort = attribute
    return KeySchema(partition=partition, sort=sort)


def key_attributes(
    schema: TableSchema,
    table_name: str,
    key: Any,
    index_name: str | None = None,
) -> dict[str, Any]:
    """Turn a handler's key into the attributes DynamoDB addresses an item by.

    A key given without the sort value the table declares, or with one it does
    not, is refused here rather than sent, because DynamoDB's own answer to
    either names the attribute and not the mistake.
    """
    keys = schema.keys_for(table_name, index_name)
    if not keys.partition.name:
        raise DatastoreError(
            f"Table {table_name!r} declares no partition key",
            resource=table_name,
        )

    attributes: dict[str, Any] = {keys.partition.name: coerce(key.partition, keys.partition.kind)}

    if keys.sort is None and key.sort is not None:
        raise DatastoreError(
            f"A sort value was given for table {table_name!r}, whose key is "
            f"{keys.partition.name!r} alone",
            resource=table_name,
        )
    if keys.sort is not None and key.sort is None:
        raise DatastoreError(
            f"Table {table_name!r} is keyed on {keys.partition.name!r} and "
            f"{keys.sort.name!r}, and no sort value was given",
            resource=table_name,
        )
    if keys.sort is not None and key.sort is not None:
        attributes[keys.sort.name] = coerce(key.sort, keys.sort.kind)
    return attributes


def key_from(schema: TableSchema, attributes: dict[str, Any]) -> Any:
    """Turn the attributes DynamoDB returned back into the key a handler gave,
    which is what an unprocessed key or operation is reported as."""
    from celerity.resources.datastore.types import ItemKey

    sort = attributes.get(schema.table.sort.name) if schema.table.sort else None
    return ItemKey(partition=attributes[schema.table.partition.name], sort=sort)


def coerce(value: Any, kind: str) -> Any:
    """Send a key value as the type the table declared for it.

    A key is a string or a number in the portable interface, because every
    document store has partition and sort values and only some of them have
    types. What DynamoDB declared decides how it is sent, so a table keyed on a
    number is addressed with a number rather than being refused.
    """
    if kind == "N":
        return value if isinstance(value, (int, float)) else int(value)
    if kind == "S":
        return value if isinstance(value, str) else str(value)
    return value


def projected(
    schema: TableSchema,
    keys: KeySchema,
    fields: list[str],
    revision_field: str,
) -> list[str]:
    """The fields a read returns, plus the ones it cannot leave out.

    The key fields go in whether or not the caller listed them, since an item
    that cannot be identified is not much of an answer, and the revision goes in
    so that a projected read still produces one a later write can require.
    """
    wanted = list(fields)
    required = [
        keys.partition.name,
        keys.sort.name if keys.sort else None,
        schema.table.partition.name,
        schema.table.sort.name if schema.table.sort else None,
        revision_field,
    ]
    for name in required:
        if name and name not in wanted:
            wanted.append(name)
    return wanted
