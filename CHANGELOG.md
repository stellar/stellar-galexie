# Changelog

All notable changes to this project will be documented in this
file. This project adheres to [Semantic Versioning](http://semver.org/).

## Unreleased

### Updates
- Bumped `golang.org/x/net` to v0.64.0 and `golang.org/x/crypto` to v0.60.0, and set the Go toolchain to 1.26.12, to fix vulnerabilities that govulncheck reports ([#116](https://github.com/stellar/stellar-galexie/pull/116)).

## [v30.0.1]

### Updates
- Bumped go-stellar-sdk to v0.9.0. Captive core now reads a ledger's meta whatever its size; a ledger whose meta was larger than 256 MiB stopped the export. Galexie now checks the datastore schema at startup and rejects a `ledgers_per_file` or `files_per_partition` of 0, or a pair whose product doesn't fit in 32 bits.

## [v30.0.0]

### Updates
- Bumped stellar-core version to v30.0.0 and go-stellar-sdk to v0.8.0 for Protocol 30 support ([#98](https://github.com/stellar/stellar-galexie/pull/98)).

## [v29.0.0]

### Updates
- Bumped stellar-core version to v29.0.0 for Protocol 29 support ([#96](https://github.com/stellar/stellar-galexie/pull/96)).

## [v28.0.1]

### Updates
- Bumped bundled stellar-core to 28.0.1 (`28.0.1-3508.947aad841`).

## [v28.0.0]

### Updates
- Bumped stellar-core version to v28.0.0 for Protocol 28 support ([#85](https://github.com/stellar/stellar-galexie/pull/85))
- Bumped `go-stellar-sdk` to v0.7.0 to pick up Protocol 28 (CAP-0083, CAP-0085) XDR, and adapted the load-test backend to the SDK's multi-bundle `LedgersFilePaths` API ([#85](https://github.com/stellar/stellar-galexie/pull/85))
- Bumped `go-stellar-sdk` to v0.7.2, the SDK release the Protocol 28 platform pins, picking up SEP-23 strkey payload length validation and protocol-order asset comparison ([#88](https://github.com/stellar/stellar-galexie/pull/88))
- Bumped `go-xdr` (transitive) to dc590f1 ([#88](https://github.com/stellar/stellar-galexie/pull/88))

## [v27.0.0]

### Updates
- Bumped stellar-core version to v27.0.0 for Protocol 27 support ([#76](https://github.com/stellar/stellar-galexie/pull/76))
- Bumped `go-stellar-sdk` to pick up Protocol 27 (CAP-0071) XDR ([#78](https://github.com/stellar/stellar-galexie/pull/78))
- Bumped `go-xdr` (transitive) to raise default XDR decode depth from 250 to 1500, required for CAP-0071 delegated Soroban credential chains ([#76](https://github.com/stellar/stellar-galexie/pull/76))

## [v26.0.0]

### Updates
- Bumped stellar-core version to v26.0.0 for Protocol 26 support ([#62](https://github.com/stellar/stellar-galexie/pull/62))

## [v25.1.1]

### Bug Fixes
- Upgraded `go-stellar-sdk` to fix `FindLatestLedgerSequence` incorrectly handling bucket paths that include a prefix (subdirectory), and added integration tests covering various bucket path configurations ([#64](https://github.com/stellar/stellar-galexie/pull/64))

## [v25.1.0]

### New Features
- Added `Filesystem` datastore support ([#53](https://github.com/stellar/stellar-galexie/pull/53))
   - Galexie can now be configured to use local filesystem storage in addition to GCS and S3.
   - Intended for testing and development, not production use.
- Added `version` command ([#54](https://github.com/stellar/stellar-galexie/pull/54))
   - New `stellar-galexie version` command displays the application version.

## [v25.0.0]

### New Features
 - Added `futurenet` support to Galexie network configuration parameter ([#42](https://github.com/stellar/stellar-galexie/pull/42)).
 - Added `detect-gaps` Command ([#43](https://github.com/stellar/stellar-galexie/pull/43))
    - New galexie `detect-gaps` command for scanning datastore to find any missing ledger sequences (gaps) within a specified range.
    - The command scans a ledger range defined by `--start` and `--end`.
    - Reports can be printed to `stdout` or saved as a JSON file using the `--output-file` flag.

    Usage:
    ```
         galexie detect-gaps --start <start_ledger> --end <end_ledger> --output-file gaps.json
    ```

### Bug Fixes

- Updated `go-stellar-sdk` to pick up the fix for captive core online mode not replaying sequence 2 ([#5866](https://github.com/stellar/go-stellar-sdk/issues/5866), [#36](https://github.com/stellar/stellar-galexie/issues/36))

## [v24.1.0]

### New Features

- Introduced a new `replace` command ([#5826](https://github.com/stellar/go-stellar-sdk/pull/5826)).
  This command allows users to fully re-export all ledgers within a specified range, explicitly overwriting any existing data files in the destination data lake.
   `stellar-galexie replace --start <start> --end <end>`

### Bug Fixes

- Correctly handle destination bucket paths that include a trailing slash ([#5831](https://github.com/stellar/go-stellar-sdk/pull/5831))

## [v24.0.0]

### New Features
 - Added new sub-command `load-test` to perform load testing on Galexie export - ([#5820](https://github.com/stellar/go-stellar-sdk/pull/5820)). It uses the (ingest/loadtest)[https://github.com/stellar/go-stellar-sdk/tree/master/ingest/loadtest] sdk tool which generates synthetic ledgers at runtime from a pre-built synthetic ledgers data file. You must create the synthetic ledgers data file first with (ingest/loadtest generator tool)[../horizon/internal/integration/generate_ledgers_test.go]. 
   ```
   ./galexie load-test --help
   ```

## [v23.0.0]

### New Features
 - Galexie can be configured to use S3 (or services which have an S3 compatible API) instead of GCS for storage ([#5748](https://github.com/stellar/go-stellar-sdk/pull/5748))

### Breaking Changes
⚠ This is a breaking change that requires a one-time update to your bucket. For detailed instructions, please see [UPGRADE.md](./UPGRADE.md).

 - Galexie now complies with [SEP-0054](https://github.com/stellar/stellar-protocol/blob/master/ecosystem/sep-0054.md) ([#5773](https://github.com/stellar/go-stellar-sdk/pull/5773))
    - Ledger file extension changed from `.zstd` to `.zst` (standard Zstandard compression extension).
    - Galexie will create a new .config.json manifest file in the data lake on its first run if one doesn't already exist.

## [v1.0.0] 

- 🎉 First release!
