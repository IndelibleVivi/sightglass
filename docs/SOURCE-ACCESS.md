# macOS Source Access Helper (Protocol v3)

`swift/sightglass-source-access/` provides an optional sandboxed macOS helper (`SightglassSourceAccess.app`) that stores a user-selected security-scoped bookmark to a single WeChat account directory (`<account>/db_storage` parent) and returns implicit bookmark bytes over private pipes to `SourceAccessLease` (`src/sightglass/runtime/source_access.py`).

## Integration in Sightglass v2

Configure an optional `source_access` block in `$SIGHTGLASS_HOME/config.json`:

- `helper_path`: absolute path to `SightglassSourceAccess.app` (validated owner-only, single-link, exact digest).
- `account_id`, `source_instance_id`: identity context used to derive the HMAC receiver proof.
- `relay_secret_keychain_account` (or pre-derived `receiver_proof`): secret lookup stays inside Python; the Keychain secret never enters the helper.
- `include_shared_config`: optional boolean (default `false`).

If the bookmark lease fails (for example after a macOS reboot shifts `st_dev`) while the current GUI session already has direct read permission (`os.access(source_root, os.R_OK)`), Steward falls back to direct read-only access instead of refusing startup. If a refresh still fails when an earlier snapshot exists, Steward stays online serving the prior snapshot and records `last_refresh_error` in `sightglass status --diagnostic`.

## Build & verification

Build with `scripts/build-source-access-helper.sh`. Protocol framing, nullable Swift `Codable` fields, error correlation, digest pinning, and identity checks are covered by `tests/unit/test_source_access.py`.
