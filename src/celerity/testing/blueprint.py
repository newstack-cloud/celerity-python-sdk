"""Parse blueprint files to map resource IDs to physical names."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import json5
import yaml

#: Fallback blueprint files this module can parse directly.
PARSEABLE_BLUEPRINTS = (
    "app.blueprint.yaml",
    "app.blueprint.yml",
    "app.blueprint.jsonc",
    "app.blueprint.json",
)

#: Blueprints written in the Celerity blueprint language. They are not YAML or
#: JSON, so they are read through the merged blueprint the CLI generates.
BLUEPRINT_LANGUAGE_FILES = ("app.bp", "app.blueprint")
BLUEPRINT_LANGUAGE_SUFFIXES = (".bp", ".blueprint")

#: The expanded blueprint ``celerity dev run`` and ``celerity dev test`` write
#: before starting the environment. It is always YAML, whatever the source format.
MERGED_BLUEPRINT = Path(".celerity") / "merged.blueprint.yaml"


class BlueprintFormatError(Exception):
    """Raised when a blueprint cannot be read in the format it is written in."""

    def __init__(self, source: str) -> None:
        self.source = source
        super().__init__(
            f"{source} is written in the Celerity blueprint language and cannot be "
            f"parsed directly. Tests read {MERGED_BLUEPRINT} instead, which is generated "
            "when the dev environment starts — run your tests through `celerity dev test`, "
            "or start the environment with `celerity dev run` first."
        )


@dataclass(frozen=True)
class BlueprintResource:
    """Resource info extracted from the blueprint."""

    resource_id: str
    type: str  # "celerity/datastore", "celerity/topic", etc.
    physical_name: str  # spec.name or fallback to resource_id


def load_blueprint_resources(
    blueprint_path: str | None = None,
) -> dict[str, BlueprintResource]:
    """Parse the app blueprint and extract resource definitions.

    Maps resource IDs (e.g., ``"usersDatastore"``) to physical names
    (e.g., ``"users"`` from ``spec.name``).
    """
    path = _resolve_blueprint_path(blueprint_path)
    if path is None:
        return {}

    with open(path) as f:
        bp = json5.load(f) if path.endswith((".json", ".jsonc")) else yaml.safe_load(f)

    resources: dict[str, BlueprintResource] = {}
    bp_resources = bp.get("resources") if isinstance(bp, dict) else None
    if not isinstance(bp_resources, dict):
        return resources

    for resource_id, resource in bp_resources.items():
        if not isinstance(resource, dict) or "type" not in resource:
            continue
        spec = resource.get("spec") or {}
        physical_name = str(spec.get("name", resource_id))
        resources[resource_id] = BlueprintResource(
            resource_id=resource_id,
            type=resource["type"],
            physical_name=physical_name,
        )

    return resources


def _resolve_blueprint_path(blueprint_path: str | None) -> str | None:
    """Resolve the blueprint to read, whether supplied by the caller or discovered.

    A supplied path follows the same rules as a discovered one: a
    blueprint-language file cannot be parsed here, so it is redirected to the
    merged blueprint the CLI generates from it.
    """
    if blueprint_path is None:
        return _find_blueprint_path()

    resolved = Path(blueprint_path).resolve()
    if resolved.suffix not in BLUEPRINT_LANGUAGE_SUFFIXES:
        return str(resolved)
    return _resolve_merged_blueprint(resolved.parent, blueprint_path)


def _find_blueprint_path() -> str | None:
    cwd = Path.cwd()

    for name in PARSEABLE_BLUEPRINTS:
        candidate = cwd / name
        if candidate.exists():
            return str(candidate.resolve())

    merged = cwd / MERGED_BLUEPRINT
    if merged.exists():
        return str(merged.resolve())

    source = next((f for f in BLUEPRINT_LANGUAGE_FILES if (cwd / f).exists()), None)
    if source is not None:
        return _resolve_merged_blueprint(cwd, source)

    return None


def _resolve_merged_blueprint(blueprint_dir: Path, source: str) -> str:
    """Find the merged blueprint generated from a blueprint-language file.

    It sits beside the blueprint, falling back to the working directory for
    projects whose tests run from elsewhere.

    Raises:
        BlueprintFormatError: If no merged blueprint exists. Continuing would
            resolve every resource to its id and fail later against
            infrastructure names that do not exist.
    """
    for directory in (blueprint_dir, Path.cwd()):
        merged = directory / MERGED_BLUEPRINT
        if merged.exists():
            return str(merged.resolve())

    raise BlueprintFormatError(source)
