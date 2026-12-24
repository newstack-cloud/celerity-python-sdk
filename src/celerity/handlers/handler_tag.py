"""The registry key a class-based consumer or schedule handler is reached by."""


def compose_handler_tag(source: str | None, method_name: str) -> str:
    """Build the key a class handler is registered under and dispatched by.

    A class handler is not reachable by any other route at runtime. HTTP
    dispatch matches the request path and WebSocket dispatch matches the route
    key, so both find their handler from the event alone; consumer and schedule
    events carry nothing that identifies a method. Module-reference resolution
    does not help either, because it imports a module and looks for a function,
    which a method on a controller class is not.

    So both sides derive the key from here rather than each forming their own.
    The scanner registers under it, the metadata extractor emits it as
    ``celerity.handler.tag``, and the transformer stamps that annotation as
    ``CELERITY_HANDLER_TAG``. When the two disagree the failure is silent: the
    function deploys, the event arrives and no handler matches.

    The method name is part of the key because a source is not unique. Several
    methods on one controller can consume the same queue or run on the same
    schedule, and keying on the source alone would register them over each
    other, leaving whichever was scanned last to receive every event.

    This is the same composition the TypeScript SDK uses, so a deploy target
    stamps one annotation whatever language the application is written in.
    """
    return f"{source}::{method_name}" if source else method_name
