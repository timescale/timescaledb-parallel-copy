# Changelog

## [0.14.2](https://github.com/timescale/timescaledb-parallel-copy/compare/v0.14.1...v0.14.2) (2026-12-21)


### Bug Fixes

* **deps:** update non-major dependencies ([#193](https://github.com/timescale/timescaledb-parallel-copy/issues/193)) ([7dc0779](https://github.com/timescale/timescaledb-parallel-copy/commit/7dc0779615b487b4c75a7f9cd6447a6c91ccc3fd))

## [0.14.1](https://github.com/timescale/timescaledb-parallel-copy/compare/v0.14.0...v0.14.1) (2026-11-25)


### Bug Fixes

* escape schema and table names in generated SQL ([#185](https://github.com/timescale/timescaledb-parallel-copy/issues/185)) ([a9614cc](https://github.com/timescale/timescaledb-parallel-copy/commit/a9614cced65038c102a9bdbe68f682ae22c22166))

## [0.14.0](https://github.com/timescale/timescaledb-parallel-copy/compare/v0.13.2...v0.14.0) (2026-11-23)


### ⚠ BREAKING CHANGES

* rename to -dangerously-enable-client-side-sorting ([#143](https://github.com/timescale/timescaledb-parallel-copy/issues/143))

### Features

* rename to -dangerously-enable-client-side-sorting ([#143](https://github.com/timescale/timescaledb-parallel-copy/issues/143)) ([505e599](https://github.com/timescale/timescaledb-parallel-copy/commit/505e59942f1513fe99570ec9bbc8f87f590f9afc))


### Bug Fixes

* **deps:** update non-major dependencies ([#181](https://github.com/timescale/timescaledb-parallel-copy/issues/181)) ([400e0fb](https://github.com/timescale/timescaledb-parallel-copy/commit/400e0fb92ef5f21dcc0b590e0ca516e59efa62b3))
* **deps:** update non-major dependencies ([#184](https://github.com/timescale/timescaledb-parallel-copy/issues/184)) ([6d27575](https://github.com/timescale/timescaledb-parallel-copy/commit/6d27575b3db210d76420df038e77f0d4d9b9d7ed))
* inline the shared renovate presets ([#178](https://github.com/timescale/timescaledb-parallel-copy/issues/178)) ([3b852f1](https://github.com/timescale/timescaledb-parallel-copy/commit/3b852f1221a80cacee82ec0fceb829a15b751ecb))
* port tests to moby types required by testcontainers v0.45 ([#182](https://github.com/timescale/timescaledb-parallel-copy/issues/182)) ([1d884e6](https://github.com/timescale/timescaledb-parallel-copy/commit/1d884e6688a32b315d9c5eacb0004586ab53e8bd))

## [0.13.2](https://github.com/timescale/timescaledb-parallel-copy/compare/v0.13.1...v0.13.2) (2026-11-10)


### Bug Fixes

* **deps:** update dependencies ([b976957](https://github.com/timescale/timescaledb-parallel-copy/commit/b9769573a7e68a5dc47aa9fc4ff14595b0805f5f))

## [0.13.1](https://github.com/timescale/timescaledb-parallel-copy/compare/v0.13.0...v0.13.1) (2026-10-15)


### Bug Fixes

* **deps:** update module github.com/docker/docker to v28 [security] ([#164](https://github.com/timescale/timescaledb-parallel-copy/issues/164)) ([f7022ea](https://github.com/timescale/timescaledb-parallel-copy/commit/f7022ead1886d22e3f0a06450e13927a15352eb4))
* **deps:** update module github.com/jackc/pgx/v5 to v5.9.2 [security] ([#163](https://github.com/timescale/timescaledb-parallel-copy/issues/163)) ([983f618](https://github.com/timescale/timescaledb-parallel-copy/commit/983f618dd6357962f31e5928f96b03df0367fa84))

## [0.13.0](https://github.com/timescale/timescaledb-parallel-copy/compare/v0.12.0...v0.13.0) (2026-05-15)


### Features

* extra info in duplicate database columns in mapping ([c33a859](https://github.com/timescale/timescaledb-parallel-copy/commit/c33a859b9d3fe883f3146bb4baeca619992ed189))
* extra info in duplicate database columns in mapping ([8ab274a](https://github.com/timescale/timescaledb-parallel-copy/commit/8ab274ad27a863d2243b9f6f200013c2f817553d))
* handle Windows-1252 encoded CSV data for UTF-8 targets ([#136](https://github.com/timescale/timescaledb-parallel-copy/issues/136)) ([78a24cd](https://github.com/timescale/timescaledb-parallel-copy/commit/78a24cd1ad8be8b43f22f17e6b9027896bf6c978))
* retry when encountering recoverable errors ([#135](https://github.com/timescale/timescaledb-parallel-copy/issues/135)) ([e0ff4d8](https://github.com/timescale/timescaledb-parallel-copy/commit/e0ff4d8445e00f6bc0486d9d901b4d26e923a2e9))


### Bug Fixes

* correct disable-direct-compress logic ([#142](https://github.com/timescale/timescaledb-parallel-copy/issues/142)) ([387bfc2](https://github.com/timescale/timescaledb-parallel-copy/commit/387bfc26f74895890f6c431b594d7efb7c8b37dc))
* treat query cancelled as recoverable error ([#148](https://github.com/timescale/timescaledb-parallel-copy/issues/148)) ([4c6e069](https://github.com/timescale/timescaledb-parallel-copy/commit/4c6e069d5e33e9b9039b0e91232c84f110bc7515))
