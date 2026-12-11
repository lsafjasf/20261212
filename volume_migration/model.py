"""Core immutable models and acceptance limits."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from enum import Enum

from volume_migration.errors import MappingError, MountNotFound


class Plane(str, Enum):
    """One complete orchestration storage mapping plane."""

    OLD = "old_orchestration_store"
    NEW = "new_orchestration_store"


class VolumePhase(str, Enum):
    PLANNED = "planned"
    COPYING = "copying"
    VERIFIED = "verified"
    READY = "ready_for_cutover"
    FENCED = "write_fenced"
    SWITCHED = "switched"
    RETIRED = "old_retired"
    FAILED = "failed"


LIMITS = {
    "volume_count": 10_000,
    "migration_deadline_s": 8 * 60,
    "switch_budget_ms": 9_000,
    "query_p99_ms": 80.0,
    "metadata_bytes": 128 * 1024 * 1024,
}


@dataclass(frozen=True, slots=True)
class VolumeSpec:
    """A volume assigned to one reload domain/node cohort."""

    volume_id: str
    domain_id: str
    container_id: str
    relative_path: str
    wave: int = 0
    size_bytes: int = 0
    file_count: int = 0


@dataclass(frozen=True, slots=True)
class MountMapping:
    """One immutable volume-to-directory mapping in a snapshot."""

    volume_id: str
    domain_id: str
    container_id: str
    plane: Plane
    store_root: str
    relative_path: str
    mount_target: str
    generation: int
    fence_epoch: int
    digest: str
    file_count: int
    size_bytes: int

    @property
    def source_path(self) -> str:
        return f"{self.store_root.rstrip('/')}/{self.relative_path}"

    def canonical_bytes(self) -> bytes:
        payload = {
            "volume_id": self.volume_id,
            "domain_id": self.domain_id,
            "container_id": self.container_id,
            "plane": self.plane.value,
            "store_root": self.store_root,
            "relative_path": self.relative_path,
            "mount_target": self.mount_target,
            "generation": self.generation,
            "fence_epoch": self.fence_epoch,
            "digest": self.digest,
            "file_count": self.file_count,
            "size_bytes": self.size_bytes,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()

    def fingerprint(self) -> str:
        return hashlib.sha256(self.canonical_bytes()).hexdigest()


@dataclass(frozen=True, slots=True)
class MappingSnapshot:
    """An atomic, single-plane reload manifest for one domain."""

    domain_id: str
    generation: int
    plane: Plane
    fence_epoch: int
    mappings: tuple[MountMapping, ...]

    def __post_init__(self) -> None:
        if not self.domain_id:
            raise MappingError("domain_id is required")
        if self.generation <= 0:
            raise MappingError("generation must be positive")
        if not self.mappings:
            raise MappingError("snapshot must contain at least one mapping")
        seen: set[str] = set()
        for mapping in self.mappings:
            if mapping.volume_id in seen:
                raise MappingError(f"duplicate volume {mapping.volume_id}")
            seen.add(mapping.volume_id)
            if mapping.domain_id != self.domain_id:
                raise MappingError(
                    f"mapping {mapping.volume_id} belongs to another domain")
            if mapping.plane != self.plane:
                raise MappingError(
                    "one reload snapshot cannot mix orchestration planes")
            if mapping.generation != self.generation:
                raise MappingError("mapping generation differs from snapshot")

    def mapping(self, volume_id: str) -> MountMapping:
        for mapping in self.mappings:
            if mapping.volume_id == volume_id:
                return mapping
        raise MountNotFound(volume_id)

    def fingerprint(self) -> str:
        digest = hashlib.sha256()
        digest.update(self.domain_id.encode())
        digest.update(b"\0")
        digest.update(str(self.generation).encode())
        digest.update(b"\0")
        digest.update(self.plane.value.encode())
        for mapping in self.mappings:
            digest.update(mapping.fingerprint().encode())
            digest.update(b"\n")
        return digest.hexdigest()

    def canonical_bytes(self) -> bytes:
        return json.dumps(
            {
                "domain_id": self.domain_id,
                "generation": self.generation,
                "plane": self.plane.value,
                "fence_epoch": self.fence_epoch,
                "fingerprint": self.fingerprint(),
                "mappings": [json.loads(m.canonical_bytes()) for m in self.mappings],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()

