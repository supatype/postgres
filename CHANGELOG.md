# Changelog

## [20.9.1](https://github.com/supatype/postgres/compare/v20.9.0...v20.9.1) (2026-12-31)


### Bug Fixes

* **pg_keyspace:** scope tenant commands and guard row-cache stores ([#273](https://github.com/supatype/postgres/issues/273)) ([3da0189](https://github.com/supatype/postgres/commit/3da0189f1879738e69aa3e29d0e5c46a81842ddc))

## [20.9.0](https://github.com/supatype/postgres/compare/v20.8.1...v20.9.0) (2026-12-31)


### Features

* **db:** add slow query statistics reader ([#270](https://github.com/supatype/postgres/issues/270)) ([948cea6](https://github.com/supatype/postgres/commit/948cea622e8f71a31284753ce80e515f19f9cb5a))


### Bug Fixes

* **pg_guard:** load pg_guard from shared_preload_libraries ([#269](https://github.com/supatype/postgres/issues/269)) ([d21013a](https://github.com/supatype/postgres/commit/d21013ac542925660c7b5aa32db51e81f77c6475))

## [20.8.1](https://github.com/supatype/postgres/compare/v20.8.0...v20.8.1) (2026-12-29)


### Bug Fixes

* **db:** tidy input handling in admin SQL and extension-script helpers ([578d59b](https://github.com/supatype/postgres/commit/578d59bf28970deaaeb08b6fbc193f2fe1d5ebeb))

## [20.8.0](https://github.com/supatype/postgres/compare/v20.7.1...v20.8.0) (2026-12-29)


### Features

* **pg_topics:** restart a standby that was cut off from its primary ([#264](https://github.com/supatype/postgres/issues/264)) ([0d0395c](https://github.com/supatype/postgres/commit/0d0395c61c2e0480d11e4669906a79c259b20533))


### Bug Fixes

* **pg_topics:** let the server stop while a worker waits for a lost standby ([#263](https://github.com/supatype/postgres/issues/263)) ([92b6dde](https://github.com/supatype/postgres/commit/92b6dde134c8932e6495bc1cc018034716186bcf))


### Performance Improvements

* **supatype_mask:** read a rule on another table once per query, not once per row ([#265](https://github.com/supatype/postgres/issues/265)) ([0bd8c67](https://github.com/supatype/postgres/commit/0bd8c675f78537a30d29458c910e00c6bf16d2f9))

## [20.7.1](https://github.com/supatype/postgres/compare/v20.7.0...v20.7.1) (2026-12-28)


### Bug Fixes

* **queues:** let Studio's SQL editor read the queues ([#261](https://github.com/supatype/postgres/issues/261)) ([3479785](https://github.com/supatype/postgres/commit/3479785473bedd1d91768ce9ea74bd83cde35e3a))

## [20.7.0](https://github.com/supatype/postgres/compare/v20.6.2...v20.7.0) (2026-12-28)


### Features

* **pg_topics:** update after a restart, change share group settings, and expire dead letters ([#257](https://github.com/supatype/postgres/issues/257)) ([d105f37](https://github.com/supatype/postgres/commit/d105f37064834b8e0bc1de3b14774b5791401c04))

## [20.6.2](https://github.com/supatype/postgres/compare/v20.6.1...v20.6.2) (2026-12-27)


### Bug Fixes

* **supatype_mask:** mask tables read through functions and in reused plans ([#255](https://github.com/supatype/postgres/issues/255)) ([326feaa](https://github.com/supatype/postgres/commit/326feaa0c6b28aef723f45a41ac8f5c6031175e9))

## [20.6.1](https://github.com/supatype/postgres/compare/v20.6.0...v20.6.1) (2026-12-27)


### Bug Fixes

* **supatype_mask:** mask every place a query can read a restricted column ([#253](https://github.com/supatype/postgres/issues/253)) ([245dc0f](https://github.com/supatype/postgres/commit/245dc0f210c4f8de255a092e93b2179d61f0d1fe))

## [20.6.0](https://github.com/supatype/postgres/compare/v20.5.2...v20.6.0) (2026-12-26)


### Features

* **pg_topics:** share groups and delayed publish in 0.2.0 ([#251](https://github.com/supatype/postgres/issues/251)) ([64d854a](https://github.com/supatype/postgres/commit/64d854a08d4d509e51d2528c76addc5a6f0c33b8))


### Bug Fixes

* **pg_keyspace:** bound what a client can make the server buffer, before AUTH too ([#249](https://github.com/supatype/postgres/issues/249)) ([702a5e6](https://github.com/supatype/postgres/commit/702a5e66e56684bcd25ba48a9b3588ce7eaf2a5d))
* **pg_topics:** rename set_max_share_hold to set_share_hold_limit ([#252](https://github.com/supatype/postgres/issues/252)) ([af09bce](https://github.com/supatype/postgres/commit/af09bce1a011f80bab070657434f2cddb20b55a7))

## [20.5.2](https://github.com/supatype/postgres/compare/v20.5.1...v20.5.2) (2026-12-24)


### Bug Fixes

* **topics:** let Studio's SQL editor read pg_topics ([#247](https://github.com/supatype/postgres/issues/247)) ([b172b5d](https://github.com/supatype/postgres/commit/b172b5d886395fdb772d6fb6e8986a9f9f1f9712))

## [20.5.1](https://github.com/supatype/postgres/compare/v20.5.0...v20.5.1) (2026-12-23)


### Bug Fixes

* **pg_topics:** offer SaslHandshake v0 and refuse Kafka admin changes to Supatype-managed topics ([#245](https://github.com/supatype/postgres/issues/245)) ([a8d8598](https://github.com/supatype/postgres/commit/a8d8598b33b251ac185c72be88830561ffb7f2ff))

## [20.5.0](https://github.com/supatype/postgres/compare/v20.4.1...v20.5.0) (2026-12-22)


### Features

* **native:** bundle pg_topics in the Linux and macOS archives ([#244](https://github.com/supatype/postgres/issues/244)) ([bec3623](https://github.com/supatype/postgres/commit/bec36235e6ffe8307a27950c0475fe5c46461315))
* **topics:** open pg_topics' Kafka listener from SUPATYPE_TOPICS_* and ask loopback for a password ([#241](https://github.com/supatype/postgres/issues/241)) ([88fc9de](https://github.com/supatype/postgres/commit/88fc9deaf422140c6038f7b50076ca8a1fe811fd))


### Bug Fixes

* **pg_topics:** tombstone memory in the sync, and stalled syncs in health() ([#240](https://github.com/supatype/postgres/issues/240)) ([93ade8c](https://github.com/supatype/postgres/commit/93ade8c94892889695d2403af05aff0a5186ddef))

## [20.4.1](https://github.com/supatype/postgres/compare/v20.4.0...v20.4.1) (2026-12-21)


### Bug Fixes

* **native:** leave pg_topics out of the native archive runtime checks ([#235](https://github.com/supatype/postgres/issues/235)) ([3cc9dbe](https://github.com/supatype/postgres/commit/3cc9dbecd5bbcda192929cba103a40210a3343af))

## [20.4.0](https://github.com/supatype/postgres/compare/v20.3.1...v20.4.0) (2026-12-21)


### Features

* **image:** bundle pg_topics, preloaded and active for the project database ([#233](https://github.com/supatype/postgres/issues/233)) ([7d79399](https://github.com/supatype/postgres/commit/7d793994b332ce27fb5a65ab40bf02567951a451))

## [20.3.1](https://github.com/supatype/postgres/compare/v20.3.0...v20.3.1) (2026-12-20)


### Bug Fixes

* **pg_keyspace:** pick up a database that installs the extension after start ([#231](https://github.com/supatype/postgres/issues/231)) ([a439667](https://github.com/supatype/postgres/commit/a439667e983e3b52e3e820e846c4573021aa2827))

## [20.3.0](https://github.com/supatype/postgres/compare/v20.2.0...v20.3.0) (2026-12-19)


### Features

* **pg_keyspace:** announce changed tables and invalidate cached rows on TRUNCATE ([#229](https://github.com/supatype/postgres/issues/229)) ([cc1b1d2](https://github.com/supatype/postgres/commit/cc1b1d2fab83451cccf02c47332405fb1e7a75d4))

## [20.2.0](https://github.com/supatype/postgres/compare/v20.1.3...v20.2.0) (2026-12-17)


### Features

* **release:** make PostgreSQL 18 the default ([ca88c9d](https://github.com/supatype/postgres/commit/ca88c9d0a9b16669ec400d5bd5a6205d5ccefc53))

## [20.1.3](https://github.com/supatype/postgres/compare/v20.1.2...v20.1.3) (2026-12-17)


### Bug Fixes

* **pg_keyspace:** release 0.6.2 with the seqlock memory-order fix ([582d6ca](https://github.com/supatype/postgres/commit/582d6ca6807c4acc5e9f4147e671d48bea14ed36))

## [20.1.2](https://github.com/supatype/postgres/compare/v20.1.1...v20.1.2) (2026-12-16)


### Bug Fixes

* **docker:** pin pg_graphql to 1.5.12 to keep GraphQL introspection ([9f6f27b](https://github.com/supatype/postgres/commit/9f6f27b18b38bc10080bfd07a79e4d24def7d90f))
* **docker:** pin pg_graphql to 1.5.12 to keep GraphQL introspection ([60d85d1](https://github.com/supatype/postgres/commit/60d85d18db69e441b9b8ae88aecef76520434145))

## [20.1.1](https://github.com/supatype/postgres/compare/v20.1.0...v20.1.1) (2026-12-16)


### Bug Fixes

* **release:** publish native archives when release-please calls the workflow ([e9cf660](https://github.com/supatype/postgres/commit/e9cf660b615838548a7ad7a12777e9e6ae7eddd0))
* **release:** publish native archives when release-please calls the workflow ([352e9e6](https://github.com/supatype/postgres/commit/352e9e69c074eb53c642666e4f4f0a750874a633))

## [20.1.0](https://github.com/supatype/postgres/compare/v20.0.0...v20.1.0) (2026-12-15)


### Features

* **release:** add the PostgreSQL 18 leg to the release matrices ([aa4e0a4](https://github.com/supatype/postgres/commit/aa4e0a4b71f39f7e6707496fa49676d959227286))
* **release:** let release-please own the version ([6afb153](https://github.com/supatype/postgres/commit/6afb1537a108362b4a31915ce48a4626530a97b8))


### Bug Fixes

* **native-archives:** allowlist wal2json in the PG18 runtime check ([9dca9b9](https://github.com/supatype/postgres/commit/9dca9b9249131e4b2fde0b5109221f70ec449df4))
* **pg_topics:** build on PostgreSQL 18 and release 0.1.2 ([d0144c8](https://github.com/supatype/postgres/commit/d0144c8e0877eb2d30aede66ff60a7b5d011ac86))
