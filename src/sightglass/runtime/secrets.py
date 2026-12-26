"""Minimal Keychain and in-memory secret store interfaces for Sightglass v2."""

from __future__ import annotations

import subprocess
from typing import Protocol

KEYCHAIN_SERVICE = "com.indeliblevivi.sightglass"


class SecretStore(Protocol):
    def get(self, account: str) -> str: ...

    def set(self, account: str, value: str) -> None: ...


class KeychainSecretStore:
    def __init__(self, service: str = KEYCHAIN_SERVICE) -> None:
        self.service = service

    def get(self, account: str) -> str:
        completed = subprocess.run(
            [
                "/usr/bin/security",
                "find-generic-password",
                "-a",
                account,
                "-s",
                self.service,
                "-w",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"Sightglass Keychain secret is unavailable: {account}")
        return completed.stdout.rstrip("\n")

    def set(self, account: str, value: str) -> None:
        completed = subprocess.run(
            [
                "/usr/bin/security",
                "add-generic-password",
                "-U",
                "-a",
                account,
                "-s",
                self.service,
                "-w",
                value,
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"could not store Sightglass Keychain secret: {account}")


class MemorySecretStore:
    """Deterministic injectable boundary for synthetic tests only."""

    def __init__(self, values: dict[str, str] | None = None) -> None:
        self.values = dict(values or {})

    def get(self, account: str) -> str:
        try:
            return self.values[account]
        except KeyError as exc:
            raise RuntimeError(f"Sightglass test secret is unavailable: {account}") from exc

    def set(self, account: str, value: str) -> None:
        self.values[account] = value
