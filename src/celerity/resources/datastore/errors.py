"""Datastore error types."""

from __future__ import annotations


class DatastoreError(Exception):
    """Error raised by datastore operations.

    Wraps underlying provider errors with a consistent interface.
    """

    def __init__(
        self,
        message: str,
        *,
        resource: str | None = None,
        cause: Exception | None = None,
    ) -> None:
        super().__init__(message)
        self.resource = resource
        self.__cause__ = cause


class ConditionalCheckFailedError(DatastoreError):
    """A precondition did not hold, so the write did not happen.

    Distinct from every other failure so that a caller can branch on it rather
    than matching on a provider's error code. The ordinary response is to read
    again and retry.
    """


class NotFoundError(DatastoreError):
    """Nothing exists under that key.

    A read reports absence as ``None`` rather than raising. This is what an
    operation that cannot return ``None`` uses instead: an ``update_item`` of a
    key that holds nothing, which the contract refuses rather than turning into
    a create.
    """


class NotSupportedError(DatastoreError):
    """The configured store cannot do this.

    Names the store and the capability, so that a handler reading the message
    learns which of the two to change.
    """

    def __init__(
        self,
        store: str,
        capability: str,
        *,
        resource: str | None = None,
        cause: Exception | None = None,
    ) -> None:
        super().__init__(
            f"{store} does not support {capability}",
            resource=resource,
            cause=cause,
        )
        self.store = store
        self.capability = capability


class InvalidRevisionError(DatastoreError):
    """A revision that did not come from a read was passed as ``if_unchanged``.

    Raised before the request is made. Writing without the precondition the
    caller asked for would be worse than failing: an uninitialised variable
    would otherwise turn a concurrency check into no check at all. To write
    against an item that carries no stored revision, pass ``UNREVISIONED``,
    which is a real revision value rather than the absence of one.
    """

    def __init__(self, *, resource: str | None = None) -> None:
        super().__init__(
            "A revision passed to if_unchanged did not come from a read. Pass the "
            "revision a read returned, or UNREVISIONED for an item that carries none.",
            resource=resource,
        )


class InvalidCursorError(DatastoreError):
    """A cursor the store did not produce.

    A cursor is the one input here an outsider chooses: a handler hands one to a
    client and takes it back on the next request.  So this is what a client sent
    rather than something the application got wrong, and a handler mapping errors
    to a response should answer it the way it answers any other bad request.

    Raised whether the cursor is malformed or merely does not belong to the query
    it was given to, since both are a client having edited one.
    """

    def __init__(
        self,
        *,
        resource: str | None = None,
        cause: Exception | None = None,
    ) -> None:
        super().__init__(
            "The cursor given did not come from this data store",
            resource=resource,
            cause=cause,
        )


class TooManyOperationsError(DatastoreError):
    """More operations than the contract's ceiling for the call.

    A programming error rather than a runtime condition, so it is reported
    before anything reaches the store: nothing is charged and nothing is partly
    applied. The ceilings are the lowest across the target stores, so that a
    batch which works in development works wherever it is deployed.
    """

    def __init__(
        self,
        operation: str,
        limit: int,
        given: int,
        *,
        resource: str | None = None,
    ) -> None:
        super().__init__(
            f"{operation} takes at most {limit} operations, given {given}",
            resource=resource,
        )
        self.operation = operation
        self.limit = limit
        self.given = given
