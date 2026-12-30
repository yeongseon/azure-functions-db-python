# Changelog

All notable changes to this project will be documented in this file.
## [0.9.4](https://github.com/yeongseon/azure-functions-db-python/compare/v0.9.3...v0.9.4) (2026-12-30)


### Bug Fixes

* **state:** raise StateStoreError for invalid checkpoint content ([#631](https://github.com/yeongseon/azure-functions-db-python/issues/631)) ([7a68c12](https://github.com/yeongseon/azure-functions-db-python/commit/7a68c1251a51d3c27d1bf642a68ab24e40aa217d))

## [0.9.3](https://github.com/yeongseon/azure-functions-db-python/compare/v0.9.2...v0.9.3) (2026-12-25)


### Bug Fixes

* **trigger:** use inspect.iscoroutinefunction for async handler rejection ([#627](https://github.com/yeongseon/azure-functions-db-python/issues/627)) ([6d09099](https://github.com/yeongseon/azure-functions-db-python/commit/6d0909977e2284be69cae8f48fc07365f8e1d0af))

## [0.9.2](https://github.com/yeongseon/azure-functions-db-python/compare/v0.9.1...v0.9.2) (2026-12-24)


### Bug Fixes

* **deps:** raise azure-storage-blob minimum so local development storage works ([#614](https://github.com/yeongseon/azure-functions-db-python/issues/614)) ([8d366b5](https://github.com/yeongseon/azure-functions-db-python/commit/8d366b53604a449116d305590542274cb642fe0b))
* **engine:** let short-lived EngineProvider instances be collected ([#619](https://github.com/yeongseon/azure-functions-db-python/issues/619)) ([4d700a6](https://github.com/yeongseon/azure-functions-db-python/commit/4d700a613c44b2ab3be50bb1181adbef4b1448b5)), refs [#572](https://github.com/yeongseon/azure-functions-db-python/issues/572)


### Performance

* **imports:** load the blob sdk only when the checkpoint store is used ([#623](https://github.com/yeongseon/azure-functions-db-python/issues/623)) ([78fe955](https://github.com/yeongseon/azure-functions-db-python/commit/78fe95595374894ce8bc0036e41af553475b84fe))

## [0.9.1](https://github.com/yeongseon/azure-functions-db-python/compare/v0.9.0...v0.9.1) (2026-12-02)


### Bug Fixes

* **decorator:** keep keyword arguments as keywords when forwarding to the wrapped callable ([#541](https://github.com/yeongseon/azure-functions-db-python/issues/541)) ([c809455](https://github.com/yeongseon/azure-functions-db-python/commit/c809455e09c9a3bd4babe49eb111aa04098edbf3)), closes [#538](https://github.com/yeongseon/azure-functions-db-python/issues/538)


### Performance

* **db:** make the poller catch-up benchmark reproducible and self-checking ([ff300e0](https://github.com/yeongseon/azure-functions-db-python/commit/ff300e056347584ed47c66fbfaa75a8676e646f3)), closes [#531](https://github.com/yeongseon/azure-functions-db-python/issues/531)

## [0.9.0](https://github.com/yeongseon/azure-functions-db-python/compare/v0.8.3...v0.9.0) (2026-11-01)


### ⚠ BREAKING CHANGES

* **poller:** make the public default normalizer checkpoint-safe ([#503](https://github.com/yeongseon/azure-functions-db-python/issues/503))

### Bug Fixes

* **async:** shut down the transaction executor after cancellation during entry ([#456](https://github.com/yeongseon/azure-functions-db-python/issues/456)) ([02e6ecc](https://github.com/yeongseon/azure-functions-db-python/commit/02e6ecc9aacedfe744caa17b0702a57221eccceb)), closes [#447](https://github.com/yeongseon/azure-functions-db-python/issues/447)
* **ci:** fail required DB integration lanes instead of masking failures ([#478](https://github.com/yeongseon/azure-functions-db-python/issues/478)) ([04a81a4](https://github.com/yeongseon/azure-functions-db-python/commit/04a81a40aecfc7b7bb71e7edf7e5ba270c65d56f))
* **config:** preserve percent-encoded connection URLs during environment expansion ([#461](https://github.com/yeongseon/azure-functions-db-python/issues/461)) ([dd05a80](https://github.com/yeongseon/azure-functions-db-python/commit/dd05a8002289f2f691fd64ad30a5ba1e51f42ae4)), closes [#438](https://github.com/yeongseon/azure-functions-db-python/issues/438)
* **decorator:** honor exposed positional signatures when injecting database parameters ([#457](https://github.com/yeongseon/azure-functions-db-python/issues/457)) ([7bd0e74](https://github.com/yeongseon/azure-functions-db-python/commit/7bd0e74e475309468861bd89086bb933f9805425)), closes [#446](https://github.com/yeongseon/azure-functions-db-python/issues/446)
* **docs:** make Quick Start imports and Blob examples executable ([#506](https://github.com/yeongseon/azure-functions-db-python/issues/506)) ([bdfaa06](https://github.com/yeongseon/azure-functions-db-python/commit/bdfaa06256620bb17924127afd8c383f90e7ce6e))
* **engine:** allow the documented StaticPool configuration ([#462](https://github.com/yeongseon/azure-functions-db-python/issues/462)) ([4b22d7c](https://github.com/yeongseon/azure-functions-db-python/commit/4b22d7c9ae9a2e3012358701c667c98ccb88db93)), closes [#437](https://github.com/yeongseon/azure-functions-db-python/issues/437)
* **engine:** distinguish same-type connection creators in the cache key ([#455](https://github.com/yeongseon/azure-functions-db-python/issues/455)) ([bc6524e](https://github.com/yeongseon/azure-functions-db-python/commit/bc6524e229da68e34ba3058e051cb20413416b35)), closes [#156](https://github.com/yeongseon/azure-functions-db-python/issues/156)
* **lease:** permit immediate acquisition after explicit release ([#460](https://github.com/yeongseon/azure-functions-db-python/issues/460)) ([a59176d](https://github.com/yeongseon/azure-functions-db-python/commit/a59176d0aa6198908d63900356e833d16ebe5814)), closes [#441](https://github.com/yeongseon/azure-functions-db-python/issues/441)
* **metadata:** isolate reflected tables by engine identity ([#463](https://github.com/yeongseon/azure-functions-db-python/issues/463)) ([d4f1b28](https://github.com/yeongseon/azure-functions-db-python/commit/d4f1b28c6801e6b5c860c93436e840b03c7ba95d))
* **poller:** honor DbConfig engine options without a provider ([#502](https://github.com/yeongseon/azure-functions-db-python/issues/502)) ([78fca25](https://github.com/yeongseon/azure-functions-db-python/commit/78fca25e0b006222bc7674d013adfd2be9567e6e))
* **poller:** make the public default normalizer checkpoint-safe ([#503](https://github.com/yeongseon/azure-functions-db-python/issues/503)) ([18615ed](https://github.com/yeongseon/azure-functions-db-python/commit/18615edf30786aafe0503ae1f674e51c3775cc09))
* **reader:** preserve the first scalar column when result labels repeat ([#459](https://github.com/yeongseon/azure-functions-db-python/issues/459)) ([e5a7b27](https://github.com/yeongseon/azure-functions-db-python/commit/e5a7b27586c2c20d7fe05d8d307dc14239fa1f0e)), closes [#444](https://github.com/yeongseon/azure-functions-db-python/issues/444)
* **retry:** isolate batch inputs across handler attempts ([#451](https://github.com/yeongseon/azure-functions-db-python/issues/451)) ([84ca563](https://github.com/yeongseon/azure-functions-db-python/commit/84ca56314f242df573d0840081e0b1d89e651931)), closes [#440](https://github.com/yeongseon/azure-functions-db-python/issues/440)
* **trigger:** reject generator handler results before checkpointing ([#454](https://github.com/yeongseon/azure-functions-db-python/issues/454)) ([dbc5fc5](https://github.com/yeongseon/azure-functions-db-python/commit/dbc5fc514be930b9c5512eda5b26f562aff2bdc0)), closes [#439](https://github.com/yeongseon/azure-functions-db-python/issues/439)

## [0.8.3](https://github.com/yeongseon/azure-functions-db-python/compare/v0.8.2...v0.8.3) (2026-10-16)


### Bug Fixes

* **ci:** require Codecov delivery only when a token is configured ([#434](https://github.com/yeongseon/azure-functions-db-python/issues/434)) ([b62252c](https://github.com/yeongseon/azure-functions-db-python/commit/b62252c14f4b48b0fa1281bf054991fa68c7a9ed))

## [0.8.2](https://github.com/yeongseon/azure-functions-db-python/compare/v0.8.1...v0.8.2) (2026-10-16)


### Bug Fixes

* **async:** avoid blocking cancellation cleanup ([#425](https://github.com/yeongseon/azure-functions-db-python/issues/425)) ([698831e](https://github.com/yeongseon/azure-functions-db-python/commit/698831eb0dca1d509ee7e893054b4869d7ceb0b5))
* **config:** propagate complete database settings to bindings ([#429](https://github.com/yeongseon/azure-functions-db-python/issues/429)) ([104ebaf](https://github.com/yeongseon/azure-functions-db-python/commit/104ebaf4900b7bac3cf1cf6013f456217a3532d1))
* **cursor:** preserve DateTime checkpoint query semantics ([#423](https://github.com/yeongseon/azure-functions-db-python/issues/423)) ([d77efcc](https://github.com/yeongseon/azure-functions-db-python/commit/d77efcc91101514ac4bdd331a0bd57e6effee48d))
* **trigger:** isolate observable checkpoint state ([#426](https://github.com/yeongseon/azure-functions-db-python/issues/426)) ([7e5d468](https://github.com/yeongseon/azure-functions-db-python/commit/7e5d46821f7461ec04fc0ff822995c334fea59c9))
* **trigger:** reject awaitable handler results ([#427](https://github.com/yeongseon/azure-functions-db-python/issues/427)) ([5d64213](https://github.com/yeongseon/azure-functions-db-python/commit/5d642137722427891b4f76cbfcbb24639719d406))
* **writer:** close connections when transaction begin fails ([#428](https://github.com/yeongseon/azure-functions-db-python/issues/428)) ([a6bfa00](https://github.com/yeongseon/azure-functions-db-python/commit/a6bfa00b4282f47c4a2831765ec7ad192ca86592))

## [0.8.1](https://github.com/yeongseon/azure-functions-db-python/compare/v0.8.0...v0.8.1) (2026-10-13)


### Bug Fixes

* **ci:** repair malformed pre-commit config indentation ([#406](https://github.com/yeongseon/azure-functions-db-python/issues/406)) ([7ff2554](https://github.com/yeongseon/azure-functions-db-python/commit/7ff2554ff3184509db983a48264910e1d890e050))

## [0.8.0](https://github.com/yeongseon/azure-functions-db-python/compare/v0.7.4...v0.8.0) (2026-10-06)


### Features

* **python:** require Python 3.11 or newer ([778355c](https://github.com/yeongseon/azure-functions-db-python/commit/778355cd8e2418bfbccf90ad3210f36ed97f12a1))

## [0.7.4](https://github.com/yeongseon/azure-functions-db-python/compare/v0.7.3...v0.7.4) (2026-10-05)


### Bug Fixes

* **deps:** align azure-functions floor at 1.21.0 ([#382](https://github.com/yeongseon/azure-functions-db-python/issues/382)) ([a4a8ec6](https://github.com/yeongseon/azure-functions-db-python/commit/a4a8ec6175f7051c101eeca3f3d6e623f170ec7d))

## [0.7.3](https://github.com/yeongseon/azure-functions-db-python/compare/v0.7.2...v0.7.3) (2026-10-03)


### Bug Fixes

* **engine:** share engines across invocations by default ([#378](https://github.com/yeongseon/azure-functions-db-python/issues/378)) ([7592f99](https://github.com/yeongseon/azure-functions-db-python/commit/7592f99b4e7032a005faaa56e2ce7b6610711ae3))
* **trigger:** ignore rows with a NULL cursor value ([#376](https://github.com/yeongseon/azure-functions-db-python/issues/376)) ([679c56e](https://github.com/yeongseon/azure-functions-db-python/commit/679c56e3642083a5fb79345134c7f9e430956e45))
* **types:** keep mypy clean with SQLAlchemy 2.1 ([#379](https://github.com/yeongseon/azure-functions-db-python/issues/379)) ([fafc943](https://github.com/yeongseon/azure-functions-db-python/commit/fafc9433bc6eee462d83fe5d2d081069b502b1db))
* **writer:** reject rows with differing columns in insert_many ([#374](https://github.com/yeongseon/azure-functions-db-python/issues/374)) ([0125f22](https://github.com/yeongseon/azure-functions-db-python/commit/0125f227cf8033778bfebb2bc917e7022b2ec681))

## [0.7.2](https://github.com/yeongseon/azure-functions-db-python/compare/v0.7.1...v0.7.2) (2026-10-03)


### Bug Fixes

* **trigger:** return None from the trigger wrapper ([#370](https://github.com/yeongseon/azure-functions-db-python/issues/370)) ([5e22c4b](https://github.com/yeongseon/azure-functions-db-python/commit/5e22c4b80bfa19d59deb3003fa1b8f6feb54e08c))

## [0.7.1](https://github.com/yeongseon/azure-functions-db-python/compare/v0.7.0...v0.7.1) (2026-10-02)


### Bug Fixes

* **trigger:** propagate lease acquisition failures ([#357](https://github.com/yeongseon/azure-functions-db-python/issues/357)) ([da8d009](https://github.com/yeongseon/azure-functions-db-python/commit/da8d0098b015147225192171ff514ec7a8c450c2))
* **trigger:** renew leases while processing batches ([#361](https://github.com/yeongseon/azure-functions-db-python/issues/361)) ([c1e1217](https://github.com/yeongseon/azure-functions-db-python/commit/c1e12173a80d1924bad1d6657a07700301a7ed09))

## [0.7.0](https://github.com/yeongseon/azure-functions-db-python/compare/v0.6.0...v0.7.0) (2026-10-01)


### Bug Fixes

* **async:** expose update and delete on the injected async writer ([#343](https://github.com/yeongseon/azure-functions-db-python/issues/343)) ([16e6f3f](https://github.com/yeongseon/azure-functions-db-python/commit/16e6f3f546628f8f7387567e9199cd0a567172b2))
* **compat:** deprecate Python 3.10 ahead of its removal ([#342](https://github.com/yeongseon/azure-functions-db-python/issues/342)) ([a5e978d](https://github.com/yeongseon/azure-functions-db-python/commit/a5e978d602388613858478e896734e6fbbc2b9c2))
* **decorator:** pass positional handler arguments to dynamic resolvers ([#344](https://github.com/yeongseon/azure-functions-db-python/issues/344)) ([969f33e](https://github.com/yeongseon/azure-functions-db-python/commit/969f33e59fadfd2b6bbc183c7ea66305936a2ddb))
* **trigger:** isolate checkpoint_before from stored state ([#346](https://github.com/yeongseon/azure-functions-db-python/issues/346)) ([0677155](https://github.com/yeongseon/azure-functions-db-python/commit/06771556ff944c697dc7bccd15dbb7e7441b3db6))


### Miscellaneous Tasks

* release 0.7.0 ([2cb0b47](https://github.com/yeongseon/azure-functions-db-python/commit/2cb0b474514ee43af339f18979f476a45f26bd76))

## [0.6.0](https://github.com/yeongseon/azure-functions-db-python/compare/v0.5.3...v0.6.0) (2026-09-29)


### Features

* **deps:** lift azure-functions &lt;2.0.0 cap on Python 3.13+ ([#301](https://github.com/yeongseon/azure-functions-db-python/issues/301)) ([80ea218](https://github.com/yeongseon/azure-functions-db-python/commit/80ea218e4236140d3638e9407458a91483b87b8e))


### Bug Fixes

* **ci:** correct release wording and stale.yml inputs ([#318](https://github.com/yeongseon/azure-functions-db-python/issues/318)) ([fe88d17](https://github.com/yeongseon/azure-functions-db-python/commit/fe88d17d316a707208543e10058140328dd38db6)), closes [#317](https://github.com/yeongseon/azure-functions-db-python/issues/317)
* **ci:** stop the format gate dropping type-changed Python paths ([#315](https://github.com/yeongseon/azure-functions-db-python/issues/315)) ([448298d](https://github.com/yeongseon/azure-functions-db-python/commit/448298da1d69af72dec841cfdb423da87984d2a4))
* **deps:** drop unsupported semver cooldown keys for github-actions ecosystem ([#299](https://github.com/yeongseon/azure-functions-db-python/issues/299)) ([a852702](https://github.com/yeongseon/azure-functions-db-python/commit/a852702f9f51984410f62908847e910c27064d9e))
* **templates:** use Conventional Commit prefixes in issue forms ([#320](https://github.com/yeongseon/azure-functions-db-python/issues/320)) ([2aaed06](https://github.com/yeongseon/azure-functions-db-python/commit/2aaed069297a9edf953523142f994d48dc194e8f))


### Documentation

* align the contributor contract with the actual configuration ([#316](https://github.com/yeongseon/azure-functions-db-python/issues/316)) ([2099c44](https://github.com/yeongseon/azure-functions-db-python/commit/2099c44fc1ced8ded1f6eca0e331edb2d925bda0))


### Miscellaneous Tasks

* adopt release-please and gate PyPI on in-chain Azure e2e ([#328](https://github.com/yeongseon/azure-functions-db-python/issues/328)) ([facbae3](https://github.com/yeongseon/azure-functions-db-python/commit/facbae3e04547f160b85e30b22bfba8a9daf813b))
* allow build/ branch prefix in branch-naming validation ([#298](https://github.com/yeongseon/azure-functions-db-python/issues/298)) ([5d5dfbc](https://github.com/yeongseon/azure-functions-db-python/commit/5d5dfbcd0ab7c92db83c86e78519ffc79432ba76))
* **deps:** bump ruff in the python-dependencies group ([#302](https://github.com/yeongseon/azure-functions-db-python/issues/302)) ([55806a8](https://github.com/yeongseon/azure-functions-db-python/commit/55806a806bb8d36d1ff4e62a50ade991443fddb7))
* **deps:** bump ruff in the python-dependencies group ([#308](https://github.com/yeongseon/azure-functions-db-python/issues/308)) ([52c1069](https://github.com/yeongseon/azure-functions-db-python/commit/52c10693d6baa01e41c4443554807f2c24132f76))
* **deps:** bump the github-actions group across 1 directory with 4 updates ([#309](https://github.com/yeongseon/azure-functions-db-python/issues/309)) ([80201d1](https://github.com/yeongseon/azure-functions-db-python/commit/80201d17f31e3990ae813dadf0584e401b651abf))
* **deps:** bump the github-actions group across 1 directory with 5 updates ([#293](https://github.com/yeongseon/azure-functions-db-python/issues/293)) ([e1009e1](https://github.com/yeongseon/azure-functions-db-python/commit/e1009e18796e0631bf3cd0d595ee40c3adc330fa))
* enforce Ruff formatting in PR quality checks ([#312](https://github.com/yeongseon/azure-functions-db-python/issues/312)) ([dc74f39](https://github.com/yeongseon/azure-functions-db-python/commit/dc74f39440556cd9e6187715ae04ab76dd2c78b0))
* harden the hatch default-env-pin lint ([#297](https://github.com/yeongseon/azure-functions-db-python/issues/297)) ([55c16de](https://github.com/yeongseon/azure-functions-db-python/commit/55c16de0f5f088ce8a73a272d7d27a03eb9c26a4))
* modernize typing and pin ruff, complete AGENTS.md, unify Azure e2e auth ([#326](https://github.com/yeongseon/azure-functions-db-python/issues/326)) ([204a752](https://github.com/yeongseon/azure-functions-db-python/commit/204a752d07066c8c9e370ac1e899154072b0c814))
* remove the unmaintained uv.lock ([#322](https://github.com/yeongseon/azure-functions-db-python/issues/322)) ([4d3741e](https://github.com/yeongseon/azure-functions-db-python/commit/4d3741eabdfbe41f8a9b2e37cde401747b3efe9c)), closes [#321](https://github.com/yeongseon/azure-functions-db-python/issues/321)

## [0.5.3] - 2026-09-11

### Bug Fixes

- Remove fragile hatch sources config and gate publish on wheel import (#239) 

### Documentation

- Codify issue-based project management convention in AGENTS.md (#282) 
- Cross-link to central worker-binding docs (#273) 

### Miscellaneous Tasks

- *(e2e)* Add missing infra/main.bicep for real-Azure deploy (#295) 
- *(release)* Produce SHA+version-matched azure-cert artifact in e2e-azure (#294) 
- *(deps)* Bump ruff in the python-dependencies group (#292) 
- *(deps)* Add non-blocking azure-functions 2.x compat lane (#291) 
- Run matrix tests on the real interpreter, not the hatch pin (#288) 
- *(deps)* Bump dependabot/fetch-metadata from 2.5.0 to 3.1.0 (#269) 
- Add hatch-matrix hygiene lint and guard ci-test matrix (#286) 
- *(deps)* Bump ruff in the python-dependencies group (#279) 
- *(deps)* Bump ruff (#267) 
- Notify cookbook to re-run e2e after PyPI release (#271) 
- *(deps)* Bump the github-actions group with 2 updates (#268) 
- *(ci)* Group dependabot updates + auto-merge patch/minor (#264) 
- *(deps)* Bump mypy from 2.3.0 to 2.3.1 (#259) 
- *(deps)* Bump ruff from 0.16.1 to 0.16.3 (#260) 

### Other

- Bump version to 0.5.3 
- *(deps)* Add Dependabot cooldown to age new releases (#284) 

### Refactor

- Split decorator.py into cohesive decorator package (#290) 

### Testing

- *(security)* Assert connection strings are never logged (#277) 
## [0.5.2] - 2026-08-14

### Documentation

- Update changelog 
- Consolidate official documentation URL onto yeongseon.dev (#254) 
- Mark package Experimental in README (en/ko/ja/zh-CN) (#237) 
- *(i18n)* Adopt best-effort translation policy with staleness banners (#246) 
- Add Branch Hygiene section to AGENTS.md 

### Miscellaneous Tasks

- Stop auto-deploying docs to GitHub Pages (#256) 
- Adopt Renovate for GitHub Actions bumps (#252) 
- Ignore agent orchestration state (.sisyphus/, .omc/) (#231) 
- *(ci)* Normalize action version-comment labels (#250) 
- Add workflow pin-hygiene lint (#248) 
- Add release-gate workflow drift lint (#244) 
- Normalize release-gate action pins to canonical SHAs (#242) 
- Add tiered pre-publish verification gate (#240) 
- Drop stale noqa directives (#228) 

### Other

- Bump version to 0.5.2 
## [0.5.1] - 2026-08-11

### Documentation

- Update changelog 
- *(release)* Require cookbook dogfood verification after publish 

### Other

- Bump version to 0.5.1 
## [0.5.0] - 2026-08-09

### Documentation

- Update changelog 
- Require translation sync in the same PR as English changes (Closes #219) (#220) 
- Lead Quick Start with runnable snippet, fold prose, add Security Scans badge (#217) (#218) 
- Add positioning blog draft (Closes #107) (#206) 
- Add SQL Server poll-trigger docker-compose example (#205) 
- Add managed-identity Azure SQL example (#204) 
- Sync async-handler rejection wording to i18n READMEs (#203) 

### Features

- *(async)* Native async writer transaction context manager (#207) 

### Miscellaneous Tasks

- *(deps)* Cap azure-functions below 2.0.0 (#227) 
- *(deps)* Bump codeql-action init+analyze to 4.37.4 atomically 
- *(deps)* Bump actions/stale from 10.4.0 to 11.0.0 (#221) 
- *(deps)* Bump ruff from 0.15.22 to 0.16.1 (#224) 
- Track issue priority via priority:* labels instead of body line (#223) 
- *(deps)* Bump github/codeql-action/init from 4.37.1 to 4.37.3 (#214) 
- *(deps)* Bump actions/checkout from 7.0.0 to 7.0.1 (#216) 
- *(deps)* Bump actions/setup-python from 6.3.0 to 7.0.0 (#215) 

### Other

- Bump version to 0.5.0 

### Refactor

- *(decorator)* Collapse async proxy classes (#196) (#212) 
- *(binding)* Extract shared reflect_table helper (#196) (#211) 
- *(decorator)* Collapse sync/async wrapper duplication (#196) (#210) 
- *(runner)* Decompose PollRunner.tick() into per-stage methods (#209) 
- *(metadata)* Type the db cross-package metadata contract (#208) 
- *(binding)* Extract shared validate_pk_columns helper (#202) 

### Testing

- *(docs)* Guard pip install token against canonical project name (#201) 
## [0.4.4] - 2026-07-18

### Bug Fixes

- *(trigger)* Apply RetryPolicy in tick() (closes #171) (#172) 
- *(ci)* Replace fragile apt Core Tools install with pinned npm (#170) 
- *(writer)* Preserve original exception when rollback fails; raise WriteError for unsupported upsert dialect 
- Emit UserWarning for no-params raw SQL queries and unimplemented RetryPolicy 
- *(trigger)* Emit debug log when cursor datetime is tz-naive and lag metric is skipped 
- *(engine)* Register atexit cleanup and harden cache key type discrimination 

### Documentation

- Update changelog 
- Enable mermaid rendering and add canonical poll-trigger diagram (#194) 
- Canonicalize pip install token and clarify async-handler semantics (#193) 
- Add discoverability metadata (pepy badge + llms.txt) (#200) 
- Add 'For AI Coding Assistants' section pointing to llms.txt (#187) 
- Add 'Read this in:' translation links to main README (#185) 
- *(examples)* Add MySQL polling-trigger docker-compose example (#175) 
- *(comparison)* Add azure-functions-db vs Official Azure SQL Bindings page (#174) 
- *(adr)* Add ADR-006 — Python wrapper over native Azure Functions extension (#173) 

### Miscellaneous Tasks

- *(deps)* Bump github/codeql-action/analyze from 4.36.2 to 4.37.1 (#176) 
- *(deps)* Bump github/codeql-action/init from 4.36.2 to 4.37.1 (#178) 
- *(deps)* Bump mypy from 2.1.0 to 2.3.0 (#183) 
- *(deps)* Bump softprops/action-gh-release from 3.0.1 to 3.0.2 (#179) 
- *(deps)* Bump actions/setup-node from 6.4.0 to 7.0.0 (#180) 
- *(deps)* Bump actions/stale from 10.3.0 to 10.4.0 (#181) 
- *(deps)* Bump ruff from 0.15.20 to 0.15.22 (#182) 
- *(test)* Align e2e marker filter and correct Codecov version comment (#195) 
- *(deps)* Bump ruff from 0.15.16 to 0.15.20 (#169) 
- *(deps)* Bump softprops/action-gh-release from 3.0.0 to 3.0.1 (#168) 
- *(deps)* Bump actions/setup-python from 6.2.0 to 6.3.0 (#166) 
- *(deps)* Bump actions/checkout from 6.0.2 to 7.0.0 (#165) 
- *(deps)* Bump github/codeql-action from 4.36.1 to 4.36.2 (#147) 
- *(deps)* Bump codecov/codecov-action from 6.0.1 to 7.0.0 (#148) 
- *(deps)* Bump ruff from 0.15.15 to 0.15.16 (#149) 
- *(ci)* Standardize Action pinning to immutable SHAs (#146) 
- *(deps)* Bump ruff from 0.15.12 to 0.15.15 (#145) 
- *(deps)* Bump github/codeql-action from 4.35.4 to 4.36.1 (#144) 
- *(deps)* Bump actions/stale from 10.2.0 to 10.3.0 (#142) 
- *(deps)* Bump codecov/codecov-action from 6.0.0 to 6.0.1 (#137) 

### Other

- Bump version to 0.4.4 

### Refactor

- *(state)* De-duplicate release_lease via _verify_lease (#198) 
## [0.4.3] - 2026-05-14

### Documentation

- Update changelog 
- Fix ecosystem table names, badges, and Part of intro line 
- Mark cookbook as dogfood, fix ecosystem table description 

### Miscellaneous Tasks

- *(deps)* Bump mypy from 1.20.2 to 2.1.0 
- *(deps)* Bump github/codeql-action from 4.35.2 to 4.35.4 
- *(release)* Fix changelog template and decouple version test from literals 

### Other

- Bump version to 0.4.3 

### Styling

- *(tests)* Sort imports in test_decorator.py 

### Testing

- Raise coverage to 95%+ and enforce via AGENTS.md and pyproject.toml 
## [0.4.2] - 2026-04-30

### Bug Fixes

- Use hatch build in publish workflow to fix empty wheel on PyPI 
## [0.4.1] - 2026-04-30

### Bug Fixes

- Update version assertion to 0.4.1 
- Bump version to 0.4.1 to fix empty PyPI wheel 
## [0.4.0] - 2026-04-29

### Bug Fixes

- *(out)* Align DbOut.set type hints with runtime contract (Sequence + runtime list-only) (#125) 
- *(writer)* Roll back active transaction on DbWriter.close() (#126) 
- *(engine)* Reject connect_args inside engine_kwargs (#124) 
- *(trigger)* Treat LeaseConflictError as no-op in PollRunner.tick() (#122) 

### Documentation

- Update changelog 
- *(async)* Document async writer transaction limitation (#129) 
- *(examples)* Add runnable PostgreSQL + Azurite poll-trigger example (#100) (#110) 
- *(trigger)* Add production checklist for polling triggers (#111) 
- *(core)* Add EngineProvider lifecycle & pooling guidance (#99) (#112) 
- *(trigger)* Add polling runtime semantics & failure scenarios page (#98) (#108) 

### Features

- *(async)* Add scalar/one/one_or_none to _AsyncDbReaderProxy (#123) 

### Miscellaneous Tasks

- *(deps)* Bump ruff from 0.15.10 to 0.15.12 (#90) 
- *(deps)* Bump mypy from 1.20.1 to 1.20.2 (#89) 
- Allow 'test/' branch prefix in branch-naming-validation (#131) 

### Other

- Bump version to 0.4.0 

### Testing

- *(observability)* Pin metrics docs/code drift contract (#127) 
- *(examples)* Add PostgreSQL poll-trigger smoke script (#130) 
## [0.3.0] - 2026-04-26

### Documentation

- Update changelog 
- *(agents)* Add Issue Conventions section to AGENTS.md 

### Features

- DbWriter.transaction() and DbReader.scalar/one/one_or_none (#95) (#97) 

### Other

- Bump version to 0.3.0 

### Testing

- Bump expected __version__ to 0.3.0 ahead of release 
## [0.2.2] - 2026-04-26

### Bug Fixes

- Align distribution name with PyPI publish name (azure-functions-db) (#92) 
- Declare wheel packages explicitly for hatchling (#91) 
- Remove stale site/ artifacts and fix broken issue template URL 

### Documentation

- Update changelog 
- Reposition README against official Azure SQL bindings (#93) (#96) 
- Replace text-only binding flow with accurate Mermaid diagrams 

### Miscellaneous Tasks

- *(deps)* Bump actions/upload-artifact from 4 to 7 
- *(deps)* Bump github/codeql-action from 4.35.1 to 4.35.2 
- *(deps)* Bump mypy from 1.20.0 to 1.20.1 
- *(deps)* Bump actions/setup-python from 5 to 6 
- *(deps)* Bump actions/github-script from 8.0.0 to 9.0.0 
- *(deps)* Bump softprops/action-gh-release from 2.6.1 to 3.0.0 
- *(deps)* Bump actions/checkout from 4 to 6 
- Update repo references for azure-functions-{feature}-python naming convention 

### Other

- Bump version to 0.2.2 

### Testing

- Bump expected __version__ to 0.2.2 ahead of release 
## [0.2.1] - 2026-04-10

### Bug Fixes

- Resolve mypy errors in e2e and integration tests (#73) 

### Documentation

- Update changelog 
- Add BYOD example apps (Oracle DB) (#76) 
- Clarify that any SQLAlchemy-compatible database works (#75) 
- Standardize ecosystem table in README 

### Miscellaneous Tasks

- Add stale.yml and maintenance.yml workflows (#78) 
- *(deps)* Bump codecov/codecov-action from 5.5.3 to 6.0.0 (#1) 
- *(deps)* Bump softprops/action-gh-release from 2.2.2 to 2.6.1 (#53) 
- Add DESIGN.md, PRD.md, i18n READMEs and bump tool versions (#71) 
- Skip e2e-azure gracefully when OIDC secrets are missing 
- Add lightweight smoke test step to publish workflow 

### Other

- Bump version to 0.2.1 

### Refactor

- Rename metadata attr to _azure_functions_metadata (#80) 
## [0.2.0] - 2026-04-09

### Bug Fixes

- Install mssql-tools18 for sqlcmd in CI MSSQL job 
- Resolve CI failures for pytest 9.x fixture marks and GPG batch mode 
- Run Azurite as step with --skipApiVersionCheck instead of service container 

### Features

- Add three-layer test architecture for all supported databases 
- Align with sibling repo conventions 

### Other

- Bump version to 0.2.0 

### Performance

- Add thread-safe metadata cache to avoid per-invocation table reflection 
## [0.1.0] - 2026-04-08

### Bug Fixes

- *(docs)* Replace relative parent links with GitHub URLs for strict mkdocs (#29) 
- Add kw_only=True to RetryPolicy and create mkdocs.yml for docs workflow (#28) 

### Documentation

- Update changelog 
- Align documentation structure with sibling repos 
- Update branding, reorder README, add lifecycle/thread-safety docs (#48) 

### Features

- Partial env var substitution, engine_kwargs passthrough (#49) 
- Add OutputResult, async docs, decorator composition validation (#47) 
- Pydantic model mapping, async proxy, cursor index warning (#32) 
- *(decorator)* Redesign db_input/db_output to data injection bindings (#31) 
- *(decorator)* Redesign API to DbFunctionApp with db_trigger, db_input, db_output (#30) 
- *(binding)* Trigger+binding integration tests and example (Phase 11) 
- *(binding)* Implement DbWriter output binding (Phase 10) (#26) 
- *(binding)* Implement DbReader input binding (Phase 9) (#25) 
- *(core)* Phase 8 — extract shared core (DbConfig, EngineProvider, serializers, types) (#24) 
- *(hardening)* Phase 7 — crash recovery tests, benchmark, and duplicate docs (#23) 
- *(observability)* Add MetricsCollector, structured logging, and lag calculation (#21) 
- *(trigger)* Add PollTrigger, db.poll() decorator, and normalizers (#20) 
- *(adapter)* Add SqlAlchemySource with cursor-based polling (#19) 
- *(state)* Add BlobCheckpointStore with ETag-based CAS leasing (#18) 
- Phase 1 - Core types, errors, trigger events, context, retry, and runner (#17) 
- Initial project scaffold — unified DB integration framework for Azure Functions Python v2 

### Miscellaneous Tasks

- *(release)* Phase 6 release prep (#22) 
- Translate docs to English and align README with series style (#16) 

### Refactor

- Rename DbFunctionApp to DbBindings, drop db_ method prefix, narrow exports (#46) 
<!-- generated by git-cliff -->
