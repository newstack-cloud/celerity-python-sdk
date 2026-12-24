"""Tests for resolving handler resource refs through the injection graph.

Deliberately without ``from __future__ import annotations``: these fixtures
declare their classes inside the test functions, and postponed annotations
would leave the constructor hints as strings that ``get_type_hints`` cannot
resolve from module globals, hiding the very edges under test.
"""

from typing import Annotated

from celerity.cli.metadata_app import build_scanned_module
from celerity.cli.resource_refs import resource_name_from_token
from celerity.cli.serializer import serialize_manifest
from celerity.decorators.controller import controller
from celerity.decorators.guards import guard
from celerity.decorators.http import get
from celerity.decorators.injectable import injectable
from celerity.decorators.module import module
from celerity.decorators.resource import use_resource
from celerity.resources.cache.params import CacheParam
from celerity.resources.datastore.params import DatastoreParam
from celerity.resources.sql_database.params import SqlDatabaseParam
from celerity.types.guard import GuardInput, GuardResult
from celerity.types.http import HttpResponse

SOURCE_FILE = "/app/src/app_module.py"
PROJECT_ROOT = "/app"


def _refs(manifest_entry: object) -> list[str]:
    annotations = getattr(manifest_entry, "annotations", {}) or {}
    return list(annotations.get("celerity.handler.resource.ref", []))


# The circular pair lives at module level because the forward reference in
# CycleServiceA has to be resolvable from module globals.
@injectable()
@use_resource("auditDatabase")
class CycleServiceA:
    def __init__(self, b: "CycleServiceB") -> None:
        self.b = b


@injectable()
@use_resource("appCache")
class CycleServiceB:
    def __init__(self, a: CycleServiceA) -> None:
        self.a = a


@controller("/cycle")
class CycleController:
    def __init__(self, a: CycleServiceA) -> None:
        self.a = a

    @get("/")
    async def list_entries(self) -> HttpResponse:
        return HttpResponse(status_code=200)


@module(controllers=[CycleController], providers=[CycleServiceA, CycleServiceB])
class CycleModule:
    pass


class TestResourceNameFromToken:
    def test_plain_resource_token(self) -> None:
        assert resource_name_from_token("celerity:cache:appCache") == "appCache"

    def test_role_qualified_sql_token(self) -> None:
        assert (
            resource_name_from_token("celerity:sqlDatabase:writer:auditDatabase") == "auditDatabase"
        )

    def test_parsed_config_token_drops_model_segment(self) -> None:
        assert resource_name_from_token("celerity:config:appConfig:parsed:Settings") == "appConfig"

    def test_default_token_names_no_resource(self) -> None:
        assert resource_name_from_token("celerity:cache:default") is None
        assert resource_name_from_token("celerity:sqlDatabase:writer:default") is None

    def test_non_resource_token(self) -> None:
        assert resource_name_from_token("some:other:token") is None


class TestRefsThroughInjectedServices:
    def test_resource_marker_on_an_injected_service(self) -> None:
        @injectable()
        class AuditService:
            def __init__(self, db: Annotated[object, SqlDatabaseParam("auditDatabase")]) -> None:
                self.db = db

        @controller("/audit")
        class AuditController:
            def __init__(self, audit: AuditService) -> None:
                self.audit = audit

            @get("/")
            async def list_entries(self) -> HttpResponse:
                return HttpResponse(status_code=200)

        @module(controllers=[AuditController], providers=[AuditService])
        class AuditModule:
            pass

        manifest = serialize_manifest(
            build_scanned_module(AuditModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        assert _refs(manifest.handlers[0]) == ["auditDatabase"]

    def test_resource_marker_on_the_controller_itself(self) -> None:
        @controller("/stats")
        class StatsController:
            def __init__(self, cache: Annotated[object, CacheParam("appCache")]) -> None:
                self.cache = cache

            @get("/")
            async def get_stats(self) -> HttpResponse:
                return HttpResponse(status_code=200)

        @module(controllers=[StatsController])
        class StatsModule:
            pass

        manifest = serialize_manifest(
            build_scanned_module(StatsModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        assert _refs(manifest.handlers[0]) == ["appCache"]

    def test_reaches_several_levels_down_the_graph(self) -> None:
        @injectable()
        class RepositoryService:
            def __init__(self, db: Annotated[object, SqlDatabaseParam("auditDatabase")]) -> None:
                self.db = db

        @injectable()
        class AuditService:
            def __init__(
                self,
                repo: RepositoryService,
                cache: Annotated[object, CacheParam("appCache")],
            ) -> None:
                self.repo = repo
                self.cache = cache

        @controller("/audit")
        class AuditController:
            def __init__(self, audit: AuditService) -> None:
                self.audit = audit

            @get("/")
            async def list_entries(self) -> HttpResponse:
                return HttpResponse(status_code=200)

        @module(
            controllers=[AuditController],
            providers=[AuditService, RepositoryService],
        )
        class AuditModule:
            pass

        manifest = serialize_manifest(
            build_scanned_module(AuditModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        assert sorted(_refs(manifest.handlers[0])) == ["appCache", "auditDatabase"]

    def test_unions_with_explicit_use_resource_and_deduplicates(self) -> None:
        @injectable()
        @use_resource("auditDatabase")
        class AuditService:
            pass

        @controller("/audit")
        @use_resource("auditDatabase", "filesBucket")
        class AuditController:
            def __init__(self, audit: AuditService) -> None:
                self.audit = audit

            @get("/")
            async def list_entries(self) -> HttpResponse:
                return HttpResponse(status_code=200)

        @module(controllers=[AuditController], providers=[AuditService])
        class AuditModule:
            pass

        manifest = serialize_manifest(
            build_scanned_module(AuditModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        assert sorted(_refs(manifest.handlers[0])) == ["auditDatabase", "filesBucket"]

    def test_does_not_leak_between_controllers(self) -> None:
        @injectable()
        @use_resource("auditDatabase")
        class AuditService:
            pass

        @controller("/audit")
        class AuditController:
            def __init__(self, audit: AuditService) -> None:
                self.audit = audit

            @get("/")
            async def list_entries(self) -> HttpResponse:
                return HttpResponse(status_code=200)

        @controller("/health")
        class HealthController:
            @get("/")
            async def check(self) -> HttpResponse:
                return HttpResponse(status_code=200)

        @module(
            controllers=[AuditController, HealthController],
            providers=[AuditService],
        )
        class AuditModule:
            pass

        manifest = serialize_manifest(
            build_scanned_module(AuditModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        health = next(h for h in manifest.handlers if h.method_name == "check")
        assert _refs(health) == []

    def test_terminates_on_a_dependency_cycle(self) -> None:
        manifest = serialize_manifest(
            build_scanned_module(CycleModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        assert sorted(_refs(manifest.handlers[0])) == ["appCache", "auditDatabase"]

    def test_guard_gets_the_resources_of_its_injected_services(self) -> None:
        @injectable()
        class PermissionService:
            def __init__(self, store: Annotated[object, DatastoreParam("usersDatastore")]) -> None:
                self.store = store

        @guard("admin")
        class AdminGuard:
            def __init__(self, perms: PermissionService) -> None:
                self.perms = perms

            async def validate(self, input: GuardInput) -> GuardResult:
                return GuardResult.allow()

        @module(guards=[AdminGuard], providers=[PermissionService])
        class GuardModule:
            pass

        manifest = serialize_manifest(
            build_scanned_module(GuardModule), SOURCE_FILE, project_root=PROJECT_ROOT
        )

        assert _refs(manifest.guard_handlers[0]) == ["usersDatastore"]
