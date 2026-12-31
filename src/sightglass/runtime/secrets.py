"""Read the source-access proof secret from macOS Keychain."""

from __future__ import annotations

import subprocess

KEYCHAIN_SERVICE = "com.indeliblevivi.sightglass"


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
