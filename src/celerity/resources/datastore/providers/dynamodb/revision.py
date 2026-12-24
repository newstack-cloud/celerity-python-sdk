"""The item revision this provider maintains, on a store that has none of its own."""

from __future__ import annotations

import secrets
from typing import TYPE_CHECKING, Any

from celerity.resources.datastore.errors import InvalidRevisionError
from celerity.resources.datastore.types import (
    UNREVISIONED,
    ItemResult,
    Revision,
    new_revision,
)

if TYPE_CHECKING:
    from celerity.resources.datastore.providers.dynamodb.expressions import ExpressionResult

REVISION_FIELD = "_celerity_rev"
"""The item attribute this provider keeps an item's revision in.

Reserved: an application must not read, write or index it, and a schema must not
declare it. Stores that maintain a version of their own, such as Firestore's
update time or Cosmos DB's ETag, do not use it.
"""


def next_revision() -> str:
    """The value a write stamps on an item.

    Random rather than a counter, because a counter would have to be read before
    it could be incremented, and not reading is the point of a revision
    precondition.
    """
    return secrets.token_hex(16)


def revision_of(item: dict[str, Any]) -> Revision:
    """Read the revision an earlier write stamped on an item.

    An item written by anything other than a Celerity SDK carries none and reads
    back as ``UNREVISIONED``, which is a real revision and not the absence of one.
    """
    stored = item.get(REVISION_FIELD)
    if isinstance(stored, str) and stored:
        return new_revision(stored)
    return UNREVISIONED


def take_revision(item: dict[str, Any]) -> ItemResult:
    """Read the revision off an item and remove the attribute, so that the
    reserved field never reaches application code whichever read produced it."""
    revision = revision_of(item)
    item.pop(REVISION_FIELD, None)
    return ItemResult(item=item, revision=revision)


def check_revision(revision: Revision | None, table_name: str) -> None:
    """Check that a revision handed to ``if_unchanged`` came from a read.

    ``None`` is how an argument that was never given arrives, so the caller
    asked for no precondition and there is nothing to check. A
    default-constructed ``Revision()`` is a variable that was never assigned,
    which would silently turn a concurrency check into no check at all, so it is
    refused before the request is made.
    """
    if revision is None:
        return
    if not isinstance(revision, Revision) or not revision.known:
        raise InvalidRevisionError(resource=table_name)


def revision_condition(revision: Revision) -> ExpressionResult:
    """The condition that requires an item to still be on the revision a read
    returned.

    An item that carries no stored revision is asserted with
    ``attribute_not_exists``, which is native and costs nothing extra, so
    read-modify-write is correct on items that predate revisions with no
    migration and no back-fill.
    """
    from celerity.resources.datastore.providers.dynamodb.expressions import ExpressionResult

    if not revision.stored:
        return ExpressionResult(
            expression="attribute_not_exists(#rev)",
            attribute_names={"#rev": REVISION_FIELD},
        )
    return ExpressionResult(
        expression="#rev = :rev",
        attribute_names={"#rev": REVISION_FIELD},
        attribute_values={":rev": revision.value},
    )
