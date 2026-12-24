"""Resolve the blueprint resources a handler reaches through its dependencies.

A controller usually does not touch a resource directly. It injects a service,
and that service declares the resource, so reading the controller's own
metadata alone sees nothing: a controller injecting an AuditService that
injects the database has no resource declaration of its own. Without walking
the injection graph the handler ends up with no link to the database, and so no
IAM grant, no environment wiring and no security group rule.

Two things declare a resource here:

* ``@use_resource("name")``, which records ``USE_RESOURCE`` metadata on the
  class or method.
* A resource marker such as ``Annotated[Cache, CacheParam("appCache")]``, which
  records nothing and instead becomes a DI token of the form
  ``celerity:cache:appCache``. These are recovered by parsing the tokens.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from celerity.di.dependency_tokens import get_class_dependency_tokens
from celerity.metadata.keys import _META_ATTR, USE_RESOURCE, get_metadata
from celerity.resources._tokens import RESOURCE_TOKEN_PREFIXES

ResourceRefResolver = Callable[[type], list[str]]


def build_resource_ref_resolver(providers: list[Any]) -> ResourceRefResolver:
    """Build a resolver over a scanned module's provider graph.

    Granularity is the injected class, not the called method: every resource
    any reachable provider declares is attributed to the handler. Narrowing
    that would need call-graph analysis, and under-reporting costs a missing
    permission at runtime, so method-level ``@use_resource`` on a reachable
    provider is included for the same reason.

    Args:
        providers: The scanned providers, used to follow registered
            dependency edges before falling back to reading a class directly.

    Returns:
        A callable taking a root class and returning the resource names it
        reaches, excluding the root's own ``USE_RESOURCE`` metadata, which
        callers already read.
    """
    dependencies_by_token: dict[Any, list[Any]] = {}
    for provider in providers:
        try:
            dependencies_by_token[provider.token] = provider.dependencies
        except TypeError:
            # An unhashable token cannot be looked up; the class fallback in
            # _dependency_tokens still covers it.
            continue

    cache: dict[type, list[str]] = {}

    def resolve(root: type) -> list[str]:
        cached = cache.get(root)
        if cached is not None:
            return cached

        refs: list[str] = []
        seen_refs: set[str] = set()
        visited: set[int] = {id(root)}
        # Seeded with the root's dependencies rather than the root itself: its
        # own class-level metadata is read by the caller, and walking its
        # methods here would give every handler on a controller the resources
        # of every other handler on it. Its dependency tokens are still walked,
        # so resource markers on the root's own constructor are picked up.
        queue: list[Any] = list(_dependency_tokens(root, dependencies_by_token))

        while queue:
            token = queue.pop(0)
            if id(token) in visited:
                continue
            visited.add(id(token))

            if isinstance(token, str):
                name = resource_name_from_token(token)
                if name is not None and name not in seen_refs:
                    seen_refs.add(name)
                    refs.append(name)
                continue

            if isinstance(token, type):
                for name in _declared_resource_names(token):
                    if name not in seen_refs:
                        seen_refs.add(name)
                        refs.append(name)

            queue.extend(_dependency_tokens(token, dependencies_by_token))

        cache[root] = refs
        return refs

    return resolve


# SQL database markers qualify the token with the role they hand out, giving
# celerity:sqlDatabase:writer:auditDatabase rather than a bare name in the
# first segment. Any such role has to be skipped over to reach the resource.
_TOKEN_ROLE_SEGMENTS = frozenset({"writer", "reader", "credentials", "instance"})


def resource_name_from_token(token: str) -> str | None:
    """Recover the blueprint resource name from a resource DI token.

    ``celerity:cache:appCache`` yields ``appCache``, and
    ``celerity:sqlDatabase:writer:auditDatabase`` yields ``auditDatabase``.
    Parsed-config tokens carry a trailing ``:parsed:<Model>`` segment, which is
    dropped.

    A ``default`` token names no resource: it means "the only resource of this
    type", which cannot be resolved without the blueprint, so it yields None
    and is left to resolution further down the pipeline.
    """
    for prefix in RESOURCE_TOKEN_PREFIXES:
        if not token.startswith(prefix):
            continue
        segments = [segment for segment in token[len(prefix) :].split(":") if segment]
        while segments and segments[0] in _TOKEN_ROLE_SEGMENTS:
            segments.pop(0)
        if not segments or segments[0] == "default":
            return None
        return segments[0]
    return None


def _dependency_tokens(
    token: Any,
    dependencies_by_token: dict[Any, list[Any]],
) -> list[Any]:
    """Return a token's dependencies.

    Falls back to reading a class directly when it is not a registered
    provider, matching how dependency validation treats implicitly
    constructable classes.
    """
    try:
        registered = dependencies_by_token.get(token)
    except TypeError:
        registered = None
    if registered is not None:
        return registered
    if isinstance(token, type):
        return get_class_dependency_tokens(token)
    return []


def _declared_resource_names(provider_class: type) -> list[str]:
    """Collect ``@use_resource`` declarations from a class and its methods."""
    names: list[str] = list(get_metadata(provider_class, USE_RESOURCE) or [])

    for attr_name in dir(provider_class):
        if attr_name.startswith("__"):
            continue
        attr = getattr(provider_class, attr_name, None)
        if attr is None:
            continue
        method_meta = getattr(attr, _META_ATTR, None)
        if isinstance(method_meta, dict):
            names.extend(method_meta.get(USE_RESOURCE, []))

    return names
