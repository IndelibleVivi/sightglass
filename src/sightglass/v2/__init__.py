"""Sightglass v2: local-first APFS snapshot steward, keyless CLI, and resource CAS."""

from __future__ import annotations

V2_VERSION = "2.0.0.dev0"
SNAPSHOT_MANIFEST_NAME = ".sightglass-snapshot.json"
SNAPSHOT_SCHEMA = "sightglass.snapshot.v2"

__all__ = ["SNAPSHOT_MANIFEST_NAME", "SNAPSHOT_SCHEMA", "V2_VERSION"]
