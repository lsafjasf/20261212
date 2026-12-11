"""Filesystem-backed reference storage and atomic directory promotion."""

from __future__ import annotations

import shutil
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

from volume_migration.checksums import DirectoryDigest, digest_directory
from volume_migration.errors import ChecksumMismatch
from volume_migration.model import MountMapping, Plane, VolumeSpec


def copy_verified_directory(
    source: Path,
    staging_parent: Path,
    volume_id: str,
    expected: DirectoryDigest | None = None,
) -> tuple[Path, DirectoryDigest]:
    """Copy a volume into a private staging directory and verify it."""

    staging_parent.mkdir(parents=True, exist_ok=True)
    staging = Path(
        tempfile.mkdtemp(prefix=f".{volume_id}.", dir=staging_parent)
    )
    try:
        shutil.copytree(
            source,
            staging,
            copy_function=shutil.copy2,
            dirs_exist_ok=True,
        )
        actual = digest_directory(staging)
        reference = expected or digest_directory(source)
        if not actual.matches(reference):
            raise ChecksumMismatch(
                f"staged copy mismatch for {volume_id}: "
                f"{reference.digest} != {actual.digest}"
            )
        return staging, actual
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def atomic_publish(staging: Path, target: Path) -> None:
    """Atomically rename a verified staging tree onto its final path."""

    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        os_rename(staging, target)
        return

    backup = target.parent / f".{target.name}.retired-{uuid.uuid4().hex[:12]}"
    os_rename(target, backup)
    try:
        os_rename(staging, target)
    except BaseException:
        os_rename(backup, target)
        raise
    shutil.rmtree(backup, ignore_errors=True)


def os_rename(source: Path, target: Path) -> None:
    import os

    os.rename(source, target)


@dataclass(slots=True)
class MigrationStorage:
    """Two roots represent the old and new orchestration stores."""

    old_root: Path
    new_root: Path

    def __post_init__(self) -> None:
        self.old_root = Path(self.old_root)
        self.new_root = Path(self.new_root)
        self.old_root.mkdir(parents=True, exist_ok=True)
        self.new_root.mkdir(parents=True, exist_ok=True)

    def source_path(self, spec: VolumeSpec) -> Path:
        return self.old_root / spec.relative_path

    def target_path(self, spec: VolumeSpec) -> Path:
        return self.new_root / spec.relative_path

    def old_mapping(
        self,
        spec: VolumeSpec,
        generation: int = 1,
        fence_epoch: int = 0,
    ) -> MountMapping:
        digest = digest_directory(self.source_path(spec))
        return MountMapping(
            volume_id=spec.volume_id,
            domain_id=spec.domain_id,
            container_id=spec.container_id,
            plane=Plane.OLD,
            store_root=str(self.old_root),
            relative_path=spec.relative_path,
            mount_target=f"/mnt/volumes/{spec.volume_id}",
            generation=generation,
            fence_epoch=fence_epoch,
            digest=digest.digest,
            file_count=digest.file_count,
            size_bytes=digest.total_bytes,
        )

    def migrate_volume(
        self,
        spec: VolumeSpec,
        generation: int,
        fence_epoch: int,
    ) -> MountMapping:
        source = self.source_path(spec)
        source_digest = digest_directory(source)
        staging, staged_digest = copy_verified_directory(
            source, self.new_root / ".staging", spec.volume_id, source_digest
        )
        target = self.target_path(spec)
        atomic_publish(staging, target)
        final_digest = digest_directory(target)
        if not final_digest.matches(source_digest):
            raise ChecksumMismatch(f"published target mismatch for {spec.volume_id}")
        return MountMapping(
            volume_id=spec.volume_id,
            domain_id=spec.domain_id,
            container_id=spec.container_id,
            plane=Plane.NEW,
            store_root=str(self.new_root),
            relative_path=spec.relative_path,
            mount_target=f"/mnt/volumes/{spec.volume_id}",
            generation=generation,
            fence_epoch=fence_epoch,
            digest=source_digest.digest,
            file_count=source_digest.file_count,
            size_bytes=source_digest.total_bytes,
        )
