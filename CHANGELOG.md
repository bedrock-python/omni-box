# Changelog

## [0.6.0](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.5.0...omni-box-v0.6.0) (2027-01-01)


### Features

* deliver outbox events as signed webhooks ([#108](https://github.com/bedrock-python/omni-box/issues/108)) ([50ce8c4](https://github.com/bedrock-python/omni-box/commit/50ce8c4df1841555d706276db033a27f1c6882e7))

## [0.5.0](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.4.0...omni-box-v0.5.0) (2026-12-29)


### Features

* support Python 3.15 ([#105](https://github.com/bedrock-python/omni-box/issues/105)) ([5509427](https://github.com/bedrock-python/omni-box/commit/5509427a61ae0edf6509518cb8d5a1a1ffd8567e))

## [0.4.0](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.3.2...omni-box-v0.4.0) (2026-12-24)


### Features

* **inbox:** add on_invalid_message for messages that can never be stored ([#98](https://github.com/bedrock-python/omni-box/issues/98)) ([5f35f61](https://github.com/bedrock-python/omni-box/commit/5f35f61bc2022219b005ff4410d9eaf7bba6b0c8))


### Bug Fixes

* **deps:** replace orjson with the patched fork meteorjson ([#92](https://github.com/bedrock-python/omni-box/issues/92)) ([a045abe](https://github.com/bedrock-python/omni-box/commit/a045abed1a873966c42ec0ec67db7494c88a7e5b))
* **inbox:** do not acknowledge a message whose transaction failed to commit ([#95](https://github.com/bedrock-python/omni-box/issues/95)) ([6b65899](https://github.com/bedrock-python/omni-box/commit/6b658996169a2b55a7c8e4ccb11b3842cb3a14a4))
* **inbox:** run each batch handler in a savepoint so one failure does not undo the batch ([#96](https://github.com/bedrock-python/omni-box/issues/96)) ([2eb6c57](https://github.com/bedrock-python/omni-box/commit/2eb6c57d6acd6fcfc6a2f24d14b5cfb8f14e2a48))
* **inbox:** stop run_forever when the rollback hides the cancellation ([#102](https://github.com/bedrock-python/omni-box/issues/102)) ([49755cf](https://github.com/bedrock-python/omni-box/commit/49755cffe9f0b07a53bf9c9262d937e770d23448))
* **kafka:** commit only up to the oldest record still in flight ([#99](https://github.com/bedrock-python/omni-box/issues/99)) ([f86336f](https://github.com/bedrock-python/omni-box/commit/f86336fdf58ceb50321a1fea354dfe18cb7342d5))
* **pipeline:** complete the row of an event the handler skipped ([#103](https://github.com/bedrock-python/omni-box/issues/103)) ([1eaa5ab](https://github.com/bedrock-python/omni-box/commit/1eaa5ab6536bb6e281e369e850fbc95ed8406e6e))
* **pipeline:** keep an open circuit breaker open until its recovery timeout ([#97](https://github.com/bedrock-python/omni-box/issues/97)) ([b7e18db](https://github.com/bedrock-python/omni-box/commit/b7e18db2cb83beb97ec1118dbcdd4a09f7942d9a))
* **postgres:** deduplicate inbox bulk_create by message ([#100](https://github.com/bedrock-python/omni-box/issues/100)) ([f34b25b](https://github.com/bedrock-python/omni-box/commit/f34b25b23355062877b2cb4a5b4e14d5f59a27ce))
* **postgres:** stop re-checking creation limits on rows read back from the table ([#94](https://github.com/bedrock-python/omni-box/issues/94)) ([7395e81](https://github.com/bedrock-python/omni-box/commit/7395e81e7507ae09b8688b16b0e8a69392088a00))
* **postgres:** store an error message that holds a NUL character ([#101](https://github.com/bedrock-python/omni-box/issues/101)) ([9c0e862](https://github.com/bedrock-python/omni-box/commit/9c0e8627d0cbe92f0ee0b5cbbd69fdbae3ec125f))

## [0.3.2](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.3.1...omni-box-v0.3.2) (2026-11-12)


### Bug Fixes

* **postgres:** default created_at and updated_at to now() so a non-UTC session does not shift them ([#79](https://github.com/bedrock-python/omni-box/issues/79)) ([54332ba](https://github.com/bedrock-python/omni-box/commit/54332baaf1fc9fb021f276705753f49aa2d173c0))

## [0.3.1](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.3.0...omni-box-v0.3.1) (2026-10-16)


### Bug Fixes

* **inbox:** rewind a message the runner does not commit instead of reading past it ([#62](https://github.com/bedrock-python/omni-box/issues/62)) ([317641f](https://github.com/bedrock-python/omni-box/commit/317641f2cfb08763338537f8e2d9d3eca99250cf)), closes [#58](https://github.com/bedrock-python/omni-box/issues/58)
* **inbox:** roll back a runner handler that returns handler_retry() and complete a skipped row ([#63](https://github.com/bedrock-python/omni-box/issues/63)) ([e78d84c](https://github.com/bedrock-python/omni-box/commit/e78d84cd8794df8ad563bc5549822da1341511da)), closes [#59](https://github.com/bedrock-python/omni-box/issues/59)
* **outbox:** back off counted retries and keep each key's events in order behind a failed one ([#64](https://github.com/bedrock-python/omni-box/issues/64)) ([d9ef2f9](https://github.com/bedrock-python/omni-box/commit/d9ef2f9994ab4b9b333691bd45604423ffb34c92)), closes [#60](https://github.com/bedrock-python/omni-box/issues/60) [#61](https://github.com/bedrock-python/omni-box/issues/61)

## [0.3.0](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.2.2...omni-box-v0.3.0) (2026-09-15)


### Features

* dishka providers for the Prometheus collectors, and one collector per prefix ([29724c2](https://github.com/bedrock-python/omni-box/commit/29724c200b7ae1326de68822a7a6215cbaa22cef)), closes [#40](https://github.com/bedrock-python/omni-box/issues/40)

## [0.2.2](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.2.1...omni-box-v0.2.2) (2026-09-14)


### Bug Fixes

* **postgres:** stop a naming convention from qualifying the check constraints twice ([e125d39](https://github.com/bedrock-python/omni-box/commit/e125d39301f4f4ec0521a87cfa23241076ceb893))

## [0.2.1](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.2.0...omni-box-v0.2.1) (2026-09-07)


### Bug Fixes

* **outbox:** stop a broker outage from spending the attempt budget ([#33](https://github.com/bedrock-python/omni-box/issues/33)) ([6252f91](https://github.com/bedrock-python/omni-box/commit/6252f9132ef609fb370e183387f447497f0cbca2))

## [0.2.0](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.1.2...omni-box-v0.2.0) (2026-09-07)


### Features

* **postgres:** expose the session a repository runs on ([#30](https://github.com/bedrock-python/omni-box/issues/30)) ([6c5d675](https://github.com/bedrock-python/omni-box/commit/6c5d67574c8bc900af94775b62dddd11ac3c8cf7)), closes [#29](https://github.com/bedrock-python/omni-box/issues/29)

## [0.1.2](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.1.1...omni-box-v0.1.2) (2026-09-06)


### Bug Fixes

* honour shutdown_requested_func and a held inbox lock ([#27](https://github.com/bedrock-python/omni-box/issues/27)) ([2ce02a6](https://github.com/bedrock-python/omni-box/commit/2ce02a6047ca129acd73479e7f407a662944f08c))

## [0.1.1](https://github.com/bedrock-python/omni-box/compare/omni-box-v0.1.0...omni-box-v0.1.1) (2026-08-28)


### Bug Fixes

* **postgres:** serialize idempotent inserts when the unique index cannot enforce the key ([#8](https://github.com/bedrock-python/omni-box/issues/8)) ([525e3a4](https://github.com/bedrock-python/omni-box/commit/525e3a419144b7c91bac81a92a0d8c1a8c7a1647)), closes [#7](https://github.com/bedrock-python/omni-box/issues/7)

## 0.1.0 (2026-05-31)


### Features

* initial omni-box library ([faf776e](https://github.com/bedrock-python/omni-box/commit/faf776eec415aa5cbfaab5ede785bacc6e09c547))


### Documentation

* drop references to internal/monorepo projects ([#2](https://github.com/bedrock-python/omni-box/issues/2)) ([5f9169c](https://github.com/bedrock-python/omni-box/commit/5f9169cb143fcb747e456e655a036f1041512a3b))

## Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
