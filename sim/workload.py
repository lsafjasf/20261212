"""Deterministic 10k-volume workload and real filesystem fixture builder."""

from __future__ import annotations

import hashlib
import json
import random
from pathlib import Path

from volume_migration.model import MountMapping, Plane, VolumeSpec

VOLUME_COUNT = 10_000
DOMAIN_COUNT = 100
COPY_WORKERS = 24


def build_specs(
    count: int = VOLUME_COUNT,
    domain_count: int = DOMAIN_COUNT,
    seed: int = 20261212,
) -> list[VolumeSpec]:
    if count % domain_count != 0:
        raise ValueError("count must be divisible by domain_count")
    rng = random.Random(seed)
    specs: list[VolumeSpec] = []
    per_domain = count // domain_count
    for index in range(count):
        domain_index = index // per_domain
        local_index = index % per_domain
        domain_id = f"domain-{domain_index:03d}"
        volume_id = f"vol-{index:08d}"
        container_index = local_index // 4
        specs.append(
            VolumeSpec(
                volume_id=volume_id,
                domain_id=domain_id,
                container_id=f"container-{domain_index:03d}-{container_index:02d}",
                relative_path=f"{domain_id}/{volume_id}",
                wave=index // 500,
                size_bytes=rng.randint(64 * 1024, 4 * 1024 * 1024),
                file_count=rng.randint(1, 8),
            )
        )
    return specs


def copy_duration_ms(spec: VolumeSpec, seed: int = 20261213) -> int:
    """Conservative modeled copy+verify time for one mount directory.

    The range intentionally includes metadata traversal, transfer, checksum and
    retry overhead.  Production capacity should replace this model with measured
    ``rsync``/storage throughput histograms; the hard bound below uses the
    maximum value and therefore does not rely on the average.
    """

    rng = random.Random(seed + int(spec.volume_id[-8:]))
    return rng.randint(300, 900)


def group_by_domain(
    specs: list[VolumeSpec],
) -> dict[str, list[VolumeSpec]]:
    groups: dict[str, list[VolumeSpec]] = {}
    for spec in specs:
        groups.setdefault(spec.domain_id, []).append(spec)
    for group in groups.values():
        group.sort(key=lambda item: item.volume_id)
    return dict(sorted(groups.items()))


def deterministic_digest(volume_id: str) -> str:
    return hashlib.sha256(f"volume:{volume_id}".encode()).hexdigest()


def synthetic_mapping(
    spec: VolumeSpec,
    plane: Plane,
    store_root: str,
    generation: int,
    fence_epoch: int,
) -> MountMapping:
    return MountMapping(
        volume_id=spec.volume_id,
        domain_id=spec.domain_id,
        container_id=spec.container_id,
        plane=plane,
        store_root=store_root,
        relative_path=spec.relative_path,
        mount_target=f"/mnt/volumes/{spec.volume_id}",
        generation=generation,
        fence_epoch=fence_epoch,
        digest=deterministic_digest(spec.volume_id),
        file_count=spec.file_count,
        size_bytes=spec.size_bytes,
    )


def create_real_volume_tree(
    root: str | Path,
    specs: list[VolumeSpec],
    seed: int = 20261214,
) -> None:
    root_path = Path(root)
    root_path.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    for spec in specs:
        volume_dir = root_path / spec.relative_path
        volume_dir.mkdir(parents=True, exist_ok=True)
        marker = spec.volume_id.encode("ascii") * 8
        (volume_dir / "volume-data.bin").write_bytes(
            marker[: rng.randint(512, 4096)]
        )
        for file_index in range(min(3, spec.file_count)):
            (volume_dir / f"file-{file_index}.txt").write_text(
                f"{spec.volume_id}:{file_index}:{rng.randint(0, 10**9)}\n",
                encoding="utf-8",
            )
        (volume_dir / "volume.json").write_text(
            json.dumps(
                {
                    "volume_id": spec.volume_id,
                    "domain_id": spec.domain_id,
                    "container_id": spec.container_id,
                    "wave": spec.wave,
                },
                sort_keys=True,
            ),
            encoding="utf-8",
        )
