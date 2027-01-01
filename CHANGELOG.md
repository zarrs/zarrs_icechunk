# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased](https://github.com/zarrs/zarrs_icechunk/compare/v0.9.1...HEAD)

## [0.9.1](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.9.1) - 2027-01-02

### Fixed
- Return `None` for missing keys in `size_key` and empty range requests, including chunks of missing arrays

## [0.9.0](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.9.0) - 2026-12-24

### Changed
- **Breaking**: Bump `icechunk` to 2.6.0

## [0.8.0](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.8.0) - 2026-12-19

### Changed
- **Breaking**: Bump `icechunk` to 2.5.0 (breaking changes)

## [0.7.1](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.7.1) - 2026-12-06

### Fixed
- `get_partial_many` returns `None` for a missing key, as `get` does, instead of an error

## [0.7.0](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.7.0) - 2026-11-30

### Changed
- **Breaking**: Bump `icechunk` to 2.4.0
- Update the `virtualizarr_netcdf` example for `icechunk` 2.4.0

## [0.6.0](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.6.0) - 2026-10-10

### Changed
- **Breaking**: Bump `icechunk` to 2.3.0
- Pin `icechunk` to `~2.3.0`
  - `icechunk` minor releases can contain breaking changes
- Bump MSRV to 1.95 in alignment with `icechunk` 2.3.0
- Update dependencies in `virtualizarr` example

## [0.5.1](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.5.1) - 2026-06-08

### Added
- Add crate features that forward `icechunk` backend features - all are enabled by default to match `icechunk`
  - `s3`, `object-store-s3`, `object-store-gcs`, `object-store-azure`, `object-store-http`, `object-store-fs`, `redirect`

## [0.5.0](https://github.com/zarrs/zarrs_icechunk/releases/tag/v0.5.0) - 2026-04-10

### Changed
- **Breaking**: Bump `icechunk` to 2.0.1

## [0.4.2] - 2026-03-21

### Changed
- Bump MSRV to 1.91 in alignment with `icechunk` 0.3.24
- Update `virtualizarr_netcdf.py` example for compatibility with new `icechunk` releases

## [0.4.1] - 2025-10-30

### Changed
- Bump MSRV to 1.89 in alignment with `icechunk` 0.3.10

### Fixed
- Fix `AsyncIcechunkStore::list_dir()` which returned keys/prefixes without the parent prefix

## [0.4.0] - 2025-09-19

### Changed
- **Breaking**: bump `zarrs_storage` to 0.4.0
- Change `makefile` to a `justfile`

### Fixed
- Make `virtualizarr_netcdf` compatible with `icechunk` 1.1.0+

## [0.3.1] - 2025-07-22

### Added
- Add trusted publishing

### Changed
- Bump MSRV to 1.86 in alignment with `icechunk` `aws` dependencies
- Update example to use `virtualizarr` 2.0 / `icechunk` 1.0

## [0.3.0] - 2025-07-11

### Changed
- Bump `icechunk` to 0.3.0

## [0.2.2] - 2025-07-05

### Added
- Add a `Virtualizarr` `NetCDF` example

### Changed
- Bump MSRV to 1.85 to match `icechunk` (v0.2.8)

## [0.2.1] - 2025-03-10

### Fixed
- Fix `AsyncIcechunkStore::list_dir()` with prefixes

## [0.2.0] - 2025-02-21

### Changed
- Bump `icechunk` to 0.2.0

## [0.1.1] - 2025-02-08

### Changed
- Bump `icechunk` to 0.1.2
  - This release had a breaking change

## [0.1.0] - 2025-02-01

### Changed
- **Breaking**: Bump `icechunk` to 0.1.0

## [0.1.0-alpha.3] - 2025-01-24

### Added
- `AsyncIcechunkStore` now supports `size[_{key,prefix}]`

### Changed
- **Breaking**: Bump `icechunk` to 0.1.0-alpha.13

## [0.1.0-alpha.2] - 2025-01-06

### Added
- Add `AsyncIcechunkStore::session()`

### Changed
- **Breaking**: Bump `icechunk` to 0.1.0-alpha.8
- **Breaking**: Bump MSRV to 1.81

### Removed
- **Breaking**: Remove `AsyncIcechunkStore::{icechunk_store,current_branch,snapshot_id,current_version,has_uncommitted_changes,reset,checkout,new_branch,commit,tag}()`
  - Instead access the underlying methods from the session with `AsyncIcechunkStore::session()`, e.g. `store.session().write().await.commit(...)`

## [0.1.0-alpha.1] - 2024-11-28

### Changed
- Bump `zarrs_storage` to 0.3.0 (`zarrs` 0.18)
- Bump `icechunk` to 0.1.0-alpha.5

## [0.1.0-alpha.0] - 2024-10-18

### Added
- Initial release

[0.4.2]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.4.2
[0.4.1]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.4.1
[0.4.0]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.4.0
[0.3.1]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.3.1
[0.3.0]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.3.0
[0.2.2]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.2.2
[0.2.1]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.2.1
[0.2.0]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.2.0
[0.1.1]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.1.1
[0.1.0]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.1.0
[0.1.0-alpha.3]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.1.0-alpha.3
[0.1.0-alpha.2]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.1.0-alpha.2
[0.1.0-alpha.1]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.1.0-alpha.1
[0.1.0-alpha.0]: https://github.com/LDeakin/zarrs_icechunk/releases/tag/v0.1.0-alpha.0
