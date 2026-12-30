# Changelog

Only the latest release keeps its distribution tarball and `SHA256SUMS`; they are removed from older
releases. See [Older versions](https://mihkels.github.io/open-messaging-benchmark/development/building-the-project/#older-versions)
for the container images and the build-from-tag command.

## [0.7.1](https://github.com/mihkels/open-messaging-benchmark/compare/v0.7.0...v0.7.1) (2026-12-30)


### Documentation

* bump zensical ([#793](https://github.com/mihkels/open-messaging-benchmark/issues/793)) ([8c709da](https://github.com/mihkels/open-messaging-benchmark/commit/8c709da6f415de8083a84a2a73c9faad8dd36531))


### Dependencies

* bump com.github.luben:zstd-jni in /drivers/java ([#801](https://github.com/mihkels/open-messaging-benchmark/issues/801)) ([c39d725](https://github.com/mihkels/open-messaging-benchmark/commit/c39d725a9b4cc6227c421b3fcb5f0c4e92b482e2))
* bump com.rabbitmq:amqp-client in /drivers/java ([#806](https://github.com/mihkels/open-messaging-benchmark/issues/806)) ([02856ef](https://github.com/mihkels/open-messaging-benchmark/commit/02856efba7924f9feb1447cc332d342b899bea01))
* bump io.micrometer:micrometer-bom in /sdk/java ([#795](https://github.com/mihkels/open-messaging-benchmark/issues/795)) ([df7e084](https://github.com/mihkels/open-messaging-benchmark/commit/df7e08499d007c2655633136f53da5acf0c95ac7))
* bump io.opentelemetry:opentelemetry-bom in /drivers/java ([#794](https://github.com/mihkels/open-messaging-benchmark/issues/794)) ([18d3d35](https://github.com/mihkels/open-messaging-benchmark/commit/18d3d350ecdfa9e903a6ccf7d88b8c86d0674b6f))
* bump libc in /sdk/rust ([#797](https://github.com/mihkels/open-messaging-benchmark/issues/797)) ([c832cf4](https://github.com/mihkels/open-messaging-benchmark/commit/c832cf46b86bf46a5fbde0211768a637db724295))
* bump org.apache.artemis:artemis-core-client in /drivers/java ([#803](https://github.com/mihkels/open-messaging-benchmark/issues/803)) ([a88cdd5](https://github.com/mihkels/open-messaging-benchmark/commit/a88cdd509e800fafeb98ebf02c1bc4d0af3ccc0f))
* bump org.apache.maven.plugins:maven-source-plugin in / ([#800](https://github.com/mihkels/open-messaging-benchmark/issues/800)) ([b162be3](https://github.com/mihkels/open-messaging-benchmark/commit/b162be33935f9e72a5a6a1cc459af9aa00c07cf2))
* bump org.apache.pulsar:pulsar-client-all in /drivers/java ([#805](https://github.com/mihkels/open-messaging-benchmark/issues/805)) ([c6103f2](https://github.com/mihkels/open-messaging-benchmark/commit/c6103f24d4f187078b7ebdf0f42d93b4b21c67f8))
* bump org.pitest:pitest-maven in / ([#796](https://github.com/mihkels/open-messaging-benchmark/issues/796)) ([8014b9c](https://github.com/mihkels/open-messaging-benchmark/commit/8014b9c27f4c3f08579b2a83809cd9800181e622))
* bump org.xerial.snappy:snappy-java in /drivers/java ([#802](https://github.com/mihkels/open-messaging-benchmark/issues/802)) ([048e09b](https://github.com/mihkels/open-messaging-benchmark/commit/048e09be1673e4fa228893892b5db91d4284ddf7))
* bump the base-images group across 2 directories with 4 updates ([#799](https://github.com/mihkels/open-messaging-benchmark/issues/799)) ([ce400c9](https://github.com/mihkels/open-messaging-benchmark/commit/ce400c9b9700f70d6986a44f1ea524299da08a6f))
* bump tokio in /sdk/rust ([#798](https://github.com/mihkels/open-messaging-benchmark/issues/798)) ([864943a](https://github.com/mihkels/open-messaging-benchmark/commit/864943a74af83a180c8a861d622a5cb1efac6a6f))

## [0.7.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.6.0...v0.7.0) (2026-12-21)


### ⚠ BREAKING CHANGES

* repackage in-tree drivers as self-contained v2 bundles, ref: #631 ([#718](https://github.com/mihkels/open-messaging-benchmark/issues/718))
* driver configuration files moved from driver-<name>/ to drivers/java/<name>/configuration/ in the checkout, the distribution and the image, for example drivers/java/kafka/configuration/kafka-latency.yaml. Installed plugin bundles stay in drivers/driver-<name>/.
* launch driver bundles through descriptor v2 command, ref: #630 ([#693](https://github.com/mihkels/open-messaging-benchmark/issues/693))
* extract java sdk from driver-api and worker core, ref: #629 ([#681](https://github.com/mihkels/open-messaging-benchmark/issues/681))
* Maven coordinates move from io.openmessaging.benchmark to io.github.mihkels.omb. External plugins must update their driver-api dependency.

### Features

* add a kafka driver to worker-rs, ref: [#617](https://github.com/mihkels/open-messaging-benchmark/issues/617) ([#618](https://github.com/mihkels/open-messaging-benchmark/issues/618)) ([1ea1b28](https://github.com/mihkels/open-messaging-benchmark/commit/1ea1b28bdde9a506db68843ff03ab5da6f023881))
* add go nats jetstream driver bundle and ci workflow, ref: [#645](https://github.com/mihkels/open-messaging-benchmark/issues/645) ([#759](https://github.com/mihkels/open-messaging-benchmark/issues/759)) ([ec27366](https://github.com/mihkels/open-messaging-benchmark/commit/ec273667dbdd1fa47e9bccbaa7483275f492273b))
* add go sdk core with loopback bundle and vector tests, ref: [#636](https://github.com/mihkels/open-messaging-benchmark/issues/636) ([#715](https://github.com/mihkels/open-messaging-benchmark/issues/715)) ([ce790dc](https://github.com/mihkels/open-messaging-benchmark/commit/ce790dccfd57da3eaa49de8aabd648d91b02ec7d))
* add info endpoint with protocol version and capabilities, ref: [#626](https://github.com/mihkels/open-messaging-benchmark/issues/626) ([#670](https://github.com/mihkels/open-messaging-benchmark/issues/670)) ([f7cdacd](https://github.com/mihkels/open-messaging-benchmark/commit/f7cdacd69ad5f8be16a82e0038ab1babb595cf46))
* add native driver compose conformance, docker images, and release bundles, ref: [#645](https://github.com/mihkels/open-messaging-benchmark/issues/645) ([#767](https://github.com/mihkels/open-messaging-benchmark/issues/767)) ([b96c9c7](https://github.com/mihkels/open-messaging-benchmark/commit/b96c9c767cd8970b2885054e5ee48ef4bf69fd23))
* add rust sdk core with loopback bundle and vector tests, ref: [#635](https://github.com/mihkels/open-messaging-benchmark/issues/635) ([#714](https://github.com/mihkels/open-messaging-benchmark/issues/714)) ([03a3701](https://github.com/mihkels/open-messaging-benchmark/commit/03a3701f4018e945f39224cd8912b855d2002494))
* add worker-rs, a rust worker behind the worker http api, ref: [#604](https://github.com/mihkels/open-messaging-benchmark/issues/604) ([#608](https://github.com/mihkels/open-messaging-benchmark/issues/608)) ([dc00c4e](https://github.com/mihkels/open-messaging-benchmark/commit/dc00c4eab56e56c0bf338e8648dc4dc6541b3de7))
* extract java sdk from driver-api and worker core, ref: [#629](https://github.com/mihkels/open-messaging-benchmark/issues/629) ([#681](https://github.com/mihkels/open-messaging-benchmark/issues/681)) ([372d00f](https://github.com/mihkels/open-messaging-benchmark/commit/372d00fd531c08d91cba7b7a406ebb8adac4c2cb))
* finalize rust sdk, migrate kafka driver, and retire worker-rs, ref: [#635](https://github.com/mihkels/open-messaging-benchmark/issues/635) ([#760](https://github.com/mihkels/open-messaging-benchmark/issues/760)) ([2e517d1](https://github.com/mihkels/open-messaging-benchmark/commit/2e517d1df5583bb18701f54b715aece5c97574bd))
* launch driver bundles through descriptor v2 command, ref: [#630](https://github.com/mihkels/open-messaging-benchmark/issues/630) ([#693](https://github.com/mihkels/open-messaging-benchmark/issues/693)) ([d71981d](https://github.com/mihkels/open-messaging-benchmark/commit/d71981d4dad415180990076d18866505bad557d3))
* make supervisor-to-driver transport language-neutral, ref: [#627](https://github.com/mihkels/open-messaging-benchmark/issues/627) ([#668](https://github.com/mihkels/open-messaging-benchmark/issues/668)) ([dc8005c](https://github.com/mihkels/open-messaging-benchmark/commit/dc8005ce2ab0edd40ac5d4f77e7095ef3da080e6))
* move groupId and packages to io.github.mihkels.omb, prepare Maven Central, ref: [#494](https://github.com/mihkels/open-messaging-benchmark/issues/494) ([#500](https://github.com/mihkels/open-messaging-benchmark/issues/500)) ([5ec7427](https://github.com/mihkels/open-messaging-benchmark/commit/5ec7427fe42274c22627565c179204d53ce3e234))
* move modules to sdk/java, framework and drivers/java, ref: [#699](https://github.com/mihkels/open-messaging-benchmark/issues/699) ([c5a49dc](https://github.com/mihkels/open-messaging-benchmark/commit/c5a49dcb21f0b6aa1b58784cdf4e9902ccc20052))
* record sdk, runtime and client library in result metadata, ref: [#632](https://github.com/mihkels/open-messaging-benchmark/issues/632) ([#676](https://github.com/mihkels/open-messaging-benchmark/issues/676)) ([7005c28](https://github.com/mihkels/open-messaging-benchmark/commit/7005c285281a50527615d1dd203d17494dc26207))
* repackage in-tree drivers as self-contained v2 bundles, ref: [#631](https://github.com/mihkels/open-messaging-benchmark/issues/631) ([#718](https://github.com/mihkels/open-messaging-benchmark/issues/718)) ([e755d9c](https://github.com/mihkels/open-messaging-benchmark/commit/e755d9c7b3c776634df46e2208f91a315148ee29))
* report client library and version in java drivers, ref: [#632](https://github.com/mihkels/open-messaging-benchmark/issues/632) ([#692](https://github.com/mihkels/open-messaging-benchmark/issues/692)) ([7d4023d](https://github.com/mihkels/open-messaging-benchmark/commit/7d4023de3bf19fb8862c9ac6d97eca694838770c))


### Bug Fixes

* assign kafka consumers at concrete start offsets, ref: [#678](https://github.com/mihkels/open-messaging-benchmark/issues/678) ([#680](https://github.com/mihkels/open-messaging-benchmark/issues/680)) ([6f11ec0](https://github.com/mihkels/open-messaging-benchmark/commit/6f11ec0cec1aa45e77156eb7b0d778fcd55b4551))
* close gaps found in the driver sdk review, ref: [#701](https://github.com/mihkels/open-messaging-benchmark/issues/701) ([#710](https://github.com/mihkels/open-messaging-benchmark/issues/710)) ([6884a62](https://github.com/mihkels/open-messaging-benchmark/commit/6884a62f829cdcfd08914cb48d0ce6d4eef83f69))
* close nats streaming publisher with unacknowledged messages, ref: [#716](https://github.com/mihkels/open-messaging-benchmark/issues/716) ([#717](https://github.com/mihkels/open-messaging-benchmark/issues/717)) ([cdb080e](https://github.com/mihkels/open-messaging-benchmark/commit/cdb080e0ad50de0877d52a3db27e4ef4bbed3d39))
* correct skew, redaction, result names, readiness and pause stalls, ref: [#506](https://github.com/mihkels/open-messaging-benchmark/issues/506) ([#527](https://github.com/mihkels/open-messaging-benchmark/issues/527)) ([150e0b1](https://github.com/mihkels/open-messaging-benchmark/commit/150e0b1e86bb90086136e4c3bf8aae1a2c6dfa58))
* count foreign RabbitMQ/JMS messages and escape report JSON, ref: [#506](https://github.com/mihkels/open-messaging-benchmark/issues/506) ([#529](https://github.com/mihkels/open-messaging-benchmark/issues/529)) ([d4f5d1a](https://github.com/mihkels/open-messaging-benchmark/commit/d4f5d1a0b7d928f3338bfc2b60a960fe743cdcf6))
* expand report diff comparability, normalize missing timestamps, and tighten validation and docs, ref: [#544](https://github.com/mihkels/open-messaging-benchmark/issues/544) ([#565](https://github.com/mihkels/open-messaging-benchmark/issues/565)) ([df8ca6f](https://github.com/mihkels/open-messaging-benchmark/commit/df8ca6f55d7e53c2b694e76ed751a239096c6f00))
* harden ProcessWorker reuse, controller shutdown, output dirs, Helm repeat jobs and clock checks, ref: [#544](https://github.com/mihkels/open-messaging-benchmark/issues/544) ([#561](https://github.com/mihkels/open-messaging-benchmark/issues/561)) ([8da930c](https://github.com/mihkels/open-messaging-benchmark/commit/8da930cb541726772afd334f299e93834a15a24d))
* harden rust and go driver sdks and launchers, ref: [#761](https://github.com/mihkels/open-messaging-benchmark/issues/761) ([#762](https://github.com/mihkels/open-messaging-benchmark/issues/762)) ([18e0f58](https://github.com/mihkels/open-messaging-benchmark/commit/18e0f582d87fa8457ac06d8f9cc13540820f1372))
* harden worker failure paths, report checks, drivers and Helm config, ref: [#506](https://github.com/mihkels/open-messaging-benchmark/issues/506) ([#528](https://github.com/mihkels/open-messaging-benchmark/issues/528)) ([9f5a8bf](https://github.com/mihkels/open-messaging-benchmark/commit/9f5a8bfaebb5b99351d9c8cd0faa52655687c9b4))
* harden worker rejections, redaction, delivery sealing, subscriptions and metrics, ref: [#544](https://github.com/mihkels/open-messaging-benchmark/issues/544) ([#558](https://github.com/mihkels/open-messaging-benchmark/issues/558)) ([1637373](https://github.com/mihkels/open-messaging-benchmark/commit/1637373dc1877d40f913726c0e70eb7d2a09a226))
* mark runs that fall behind their send schedule as invalid, ref: [#598](https://github.com/mihkels/open-messaging-benchmark/issues/598) ([#599](https://github.com/mihkels/open-messaging-benchmark/issues/599)) ([977c9de](https://github.com/mihkels/open-messaging-benchmark/commit/977c9dee83af4287d0ee2b56e98b5f99b382fbc9))
* patch vulnerable driver client transitives, ref: [#504](https://github.com/mihkels/open-messaging-benchmark/issues/504) ([#505](https://github.com/mihkels/open-messaging-benchmark/issues/505)) ([08418be](https://github.com/mihkels/open-messaging-benchmark/commit/08418be0331777874ba1c9297ebd617a4245ef06))
* resolve 0.7.0 release blockers, ref: [#787](https://github.com/mihkels/open-messaging-benchmark/issues/787) ([#789](https://github.com/mihkels/open-messaging-benchmark/issues/789)) ([4da80a7](https://github.com/mihkels/open-messaging-benchmark/commit/4da80a7c534716f94bde9863956fdcc4e70d3a5c))
* smaller audit findings in worker health, metrics, templates and reports, ref: [#530](https://github.com/mihkels/open-messaging-benchmark/issues/530) ([#541](https://github.com/mihkels/open-messaging-benchmark/issues/541)) ([cafbc1a](https://github.com/mihkels/open-messaging-benchmark/commit/cafbc1a36c1adb14510cdea4f6f58f8390336a5b))
* stripe latency recorders and the callback gate across producer threads, ref: [#593](https://github.com/mihkels/open-messaging-benchmark/issues/593) ([#595](https://github.com/mihkels/open-messaging-benchmark/issues/595)) ([bffb2c3](https://github.com/mihkels/open-messaging-benchmark/commit/bffb2c39e44ad11591a3e4574fb26a198d7ac635))
* upgrade al2023 packages past locked release and drop yanked crate, ref: [#665](https://github.com/mihkels/open-messaging-benchmark/issues/665) ([#666](https://github.com/mihkels/open-messaging-benchmark/issues/666)) ([92336ef](https://github.com/mihkels/open-messaging-benchmark/commit/92336ef9c0e0b23ec99e1dbbdae2cea40f1fdabb))
* write harness supervisor endpoint atomically, ref: [#724](https://github.com/mihkels/open-messaging-benchmark/issues/724) ([#727](https://github.com/mihkels/open-messaging-benchmark/issues/727)) ([4c3baca](https://github.com/mihkels/open-messaging-benchmark/commit/4c3bacaf862e11d3e8e82d2f9d9d83e2153bd37c))


### Performance

* feed the micrometer latency timers off the send path, ref: [#597](https://github.com/mihkels/open-messaging-benchmark/issues/597) ([#601](https://github.com/mihkels/open-messaging-benchmark/issues/601)) ([a373397](https://github.com/mihkels/open-messaging-benchmark/commit/a373397ada153f8d3b508bc3b6927383146a2325))
* make the synthetic fixture send path share nothing and add a --consumers harness flag, ref: [#600](https://github.com/mihkels/open-messaging-benchmark/issues/600) ([#602](https://github.com/mihkels/open-messaging-benchmark/issues/602)) ([759d1da](https://github.com/mihkels/open-messaging-benchmark/commit/759d1da5bffdea0094295e188f3c8233706d4203))


### Refactoring

* extract worker-protocol module from benchmark-framework, ref: [#628](https://github.com/mihkels/open-messaging-benchmark/issues/628) ([#671](https://github.com/mihkels/open-messaging-benchmark/issues/671)) ([a22f612](https://github.com/mihkels/open-messaging-benchmark/commit/a22f6121e3f1ef987865da6e32128d2e686efa3d))
* organize driver configurations and helm templates, ref: [#621](https://github.com/mihkels/open-messaging-benchmark/issues/621) ([#721](https://github.com/mihkels/open-messaging-benchmark/issues/721)) ([5598340](https://github.com/mihkels/open-messaging-benchmark/commit/55983400979800c60ac68c971210dc48919cdb5c))
* reduce nullable values in main code, ref: [#594](https://github.com/mihkels/open-messaging-benchmark/issues/594) ([#596](https://github.com/mihkels/open-messaging-benchmark/issues/596)) ([4126311](https://github.com/mihkels/open-messaging-benchmark/commit/41263113552cc8c69ea087d4c840256febb9803d))


### Documentation

* accept adr 0021 with the harness gate result, ref: [#590](https://github.com/mihkels/open-messaging-benchmark/issues/590) ([#603](https://github.com/mihkels/open-messaging-benchmark/issues/603)) ([056c74d](https://github.com/mihkels/open-messaging-benchmark/commit/056c74d3e32b772188b41f420bbff596d8bf3c7a))
* add a tool-neutral AGENTS.md for coding agents, ref: [#542](https://github.com/mihkels/open-messaging-benchmark/issues/542) ([#543](https://github.com/mihkels/open-messaging-benchmark/issues/543)) ([84a33b7](https://github.com/mihkels/open-messaging-benchmark/commit/84a33b791c4d554156e411d8db3c603324e4fdb7))
* add adr 0025 for a monorepo with independent build roots, ref: [#698](https://github.com/mihkels/open-messaging-benchmark/issues/698) ([#702](https://github.com/mihkels/open-messaging-benchmark/issues/702)) ([d9f1a58](https://github.com/mihkels/open-messaging-benchmark/commit/d9f1a5840ea656c5570409c8079c9ab81e71eb53))
* add adrs 0023 and 0024 for language-neutral drivers and a drivers repository, ref: [#622](https://github.com/mihkels/open-messaging-benchmark/issues/622) ([#650](https://github.com/mihkels/open-messaging-benchmark/issues/650)) ([560a5a7](https://github.com/mihkels/open-messaging-benchmark/commit/560a5a7e80a42961a6324c1265a1644f99cccea5))
* add driver implementation guides for rust and go, ref: [#638](https://github.com/mihkels/open-messaging-benchmark/issues/638) ([#726](https://github.com/mihkels/open-messaging-benchmark/issues/726)) ([8ea0547](https://github.com/mihkels/open-messaging-benchmark/commit/8ea05473b65cd0c6767e259e0319efc38b1041bc))
* bump llmstxt-standalone in /docs in the docs-tooling group ([#776](https://github.com/mihkels/open-messaging-benchmark/issues/776)) ([8ebbeea](https://github.com/mihkels/open-messaging-benchmark/commit/8ebbeea8b8e662f52a979e6553667cddf1bedee3))
* Bump zensical in /docs in the docs-tooling group ([#534](https://github.com/mihkels/open-messaging-benchmark/issues/534)) ([d5346d3](https://github.com/mihkels/open-messaging-benchmark/commit/d5346d36bf9be5cbf7383e0a07523ebed1030173))
* Bump zensical in /docs in the docs-tooling group ([#562](https://github.com/mihkels/open-messaging-benchmark/issues/562)) ([9256e7d](https://github.com/mihkels/open-messaging-benchmark/commit/9256e7d6d80e4df5d228216adf9d3762e050b603))
* bump zensical in /docs in the docs-tooling group ([#655](https://github.com/mihkels/open-messaging-benchmark/issues/655)) ([8792556](https://github.com/mihkels/open-messaging-benchmark/commit/879255614a49cc69462217ffc6fa5e0dd911df32))
* bump zensical in /docs in the docs-tooling group ([#684](https://github.com/mihkels/open-messaging-benchmark/issues/684)) ([ae7b139](https://github.com/mihkels/open-messaging-benchmark/commit/ae7b139807e2136d359caf5713c7a5a60f1a9bdb))
* bump zensical in /docs in the docs-tooling group ([#686](https://github.com/mihkels/open-messaging-benchmark/issues/686)) ([264d924](https://github.com/mihkels/open-messaging-benchmark/commit/264d9245e12ff3bfc93fd1c562c3aa2e065e27eb))
* clarify adr 0023 and adr 0024 protocol, bundling and publishing details, ref: [#651](https://github.com/mihkels/open-messaging-benchmark/issues/651) ([#652](https://github.com/mihkels/open-messaging-benchmark/issues/652)) ([535c481](https://github.com/mihkels/open-messaging-benchmark/commit/535c481f1b7f50cf172636b58ddaeefd0dbcafc7))
* define the adr process and backfill adrs for existing decisions, ref: [#577](https://github.com/mihkels/open-messaging-benchmark/issues/577) ([#580](https://github.com/mihkels/open-messaging-benchmark/issues/580)) ([74fad3b](https://github.com/mihkels/open-messaging-benchmark/commit/74fad3bc63983f77b6b4a95e1d7fb56f480f1c28))
* generate llms.txt for the documentation site, ref: [#566](https://github.com/mihkels/open-messaging-benchmark/issues/566) ([#567](https://github.com/mihkels/open-messaging-benchmark/issues/567)) ([6931e02](https://github.com/mihkels/open-messaging-benchmark/commit/6931e0282f06a92c048c944cc03560d57f57a937))
* keep the landing page and blog out of docs versioning, ref: [#749](https://github.com/mihkels/open-messaging-benchmark/issues/749) ([#750](https://github.com/mihkels/open-messaging-benchmark/issues/750)) ([890eeca](https://github.com/mihkels/open-messaging-benchmark/commit/890eeca874dd25ffb4b616c1e9d4c1cc35d2de46))
* let the home page comparison fill the section, ref: [#586](https://github.com/mihkels/open-messaging-benchmark/issues/586) ([#587](https://github.com/mihkels/open-messaging-benchmark/issues/587)) ([83732d4](https://github.com/mihkels/open-messaging-benchmark/commit/83732d4aa802c31f87393e7f03ebcf95e68f5099))
* present the project as derived from OMB, not a fork, ref: [#584](https://github.com/mihkels/open-messaging-benchmark/issues/584) ([#585](https://github.com/mihkels/open-messaging-benchmark/issues/585)) ([dc432d2](https://github.com/mihkels/open-messaging-benchmark/commit/dc432d2a57d8bc503178ec6093341c1e84e7bf62))
* preserve blog front matter in header guidance, ref: [#663](https://github.com/mihkels/open-messaging-benchmark/issues/663) ([#664](https://github.com/mihkels/open-messaging-benchmark/issues/664)) ([4e17832](https://github.com/mihkels/open-messaging-benchmark/commit/4e1783281dc2f7405c563d0b6b0dc72aa925de76))
* prevent audit setup and scan coverage mistakes, ref: [#696](https://github.com/mihkels/open-messaging-benchmark/issues/696) ([#697](https://github.com/mihkels/open-messaging-benchmark/issues/697)) ([31f33e7](https://github.com/mihkels/open-messaging-benchmark/commit/31f33e7877f9edf132bdfde4a10eaaca59efe842))
* propose adr 0021 for an optional rust worker behind the worker api, ref: [#588](https://github.com/mihkels/open-messaging-benchmark/issues/588) ([#589](https://github.com/mihkels/open-messaging-benchmark/issues/589)) ([24750d0](https://github.com/mihkels/open-messaging-benchmark/commit/24750d0a1ae4273bf849ef51c309bcce58c9a499))
* publish versioned docs with a version selector, ref: [#745](https://github.com/mihkels/open-messaging-benchmark/issues/745) ([#747](https://github.com/mihkels/open-messaging-benchmark/issues/747)) ([96a3121](https://github.com/mihkels/open-messaging-benchmark/commit/96a312137efa1f227af4d942e03acd527bfaf853))
* show the comparison under the home page hero, ref: [#591](https://github.com/mihkels/open-messaging-benchmark/issues/591) ([#592](https://github.com/mihkels/open-messaging-benchmark/issues/592)) ([3c80bd4](https://github.com/mihkels/open-messaging-benchmark/commit/3c80bd42277ccb8cdf330a9e6da343de159024ed))
* specify driver process protocol as openapi with golden fixtures, ref: [#624](https://github.com/mihkels/open-messaging-benchmark/issues/624) ([#653](https://github.com/mihkels/open-messaging-benchmark/issues/653)) ([cbb5c33](https://github.com/mihkels/open-messaging-benchmark/commit/cbb5c334716a2ec8a6bb3035bb7c3b120b474ece))
* specify hot-loop and statistics semantics of driver protocol, ref: [#625](https://github.com/mihkels/open-messaging-benchmark/issues/625) ([#667](https://github.com/mihkels/open-messaging-benchmark/issues/667)) ([16aa522](https://github.com/mihkels/open-messaging-benchmark/commit/16aa5229d953d1947638300d76e3c0e044bad35b))


### Dependencies

* bump amazoncorretto ([#679](https://github.com/mihkels/open-messaging-benchmark/issues/679)) ([0925b6b](https://github.com/mihkels/open-messaging-benchmark/commit/0925b6bb9351e5289b2b4161c614d2b0f93cf8c9))
* Bump at.yawk.lz4:lz4-java from 1.11.4 to 1.14.1 ([#536](https://github.com/mihkels/open-messaging-benchmark/issues/536)) ([3a41d20](https://github.com/mihkels/open-messaging-benchmark/commit/3a41d20c4c9616c9e853bd1a81d8a311a5f6410e))
* bump at.yawk.lz4:lz4-java from 1.14.1 to 1.15.0 ([#660](https://github.com/mihkels/open-messaging-benchmark/issues/660)) ([93f6e90](https://github.com/mihkels/open-messaging-benchmark/commit/93f6e90ef8d8c985b67c2bb4a31c845287252242))
* bump at.yawk.lz4:lz4-java in /drivers/java ([#777](https://github.com/mihkels/open-messaging-benchmark/issues/777)) ([31ecae1](https://github.com/mihkels/open-messaging-benchmark/commit/31ecae1124d9577e576cc27b2d439cd51080a0c1))
* bump base64 from 0.22.1 to 0.23.1 in /sdk/rust ([#775](https://github.com/mihkels/open-messaging-benchmark/issues/775)) ([ae7551c](https://github.com/mihkels/open-messaging-benchmark/commit/ae7551ccc409d4e5e4d158aa5db70d67cf8b1282))
* Bump com.diffplug.spotless:spotless-maven-plugin ([#614](https://github.com/mihkels/open-messaging-benchmark/issues/614)) ([772cfd6](https://github.com/mihkels/open-messaging-benchmark/commit/772cfd6ac1080ab5ca4bbd8690c8a98513cb959f))
* bump com.fasterxml.jackson.core:jackson-core in /drivers/java ([#778](https://github.com/mihkels/open-messaging-benchmark/issues/778)) ([0e238ba](https://github.com/mihkels/open-messaging-benchmark/commit/0e238ba0805812ac48814d515c922a4e59d6092a))
* bump com.fasterxml.jackson.core:jackson-databind in /drivers/java ([#781](https://github.com/mihkels/open-messaging-benchmark/issues/781)) ([faf8ab2](https://github.com/mihkels/open-messaging-benchmark/commit/faf8ab298956e87f90eea2f4c525fd16c56468a2))
* Bump com.github.luben:zstd-jni from 1.5.7-28 to 1.6.0-1 ([#610](https://github.com/mihkels/open-messaging-benchmark/issues/610)) ([6019e18](https://github.com/mihkels/open-messaging-benchmark/commit/6019e18d42ec7f9f4254c6af82d5e928fd950b27))
* bump com.github.luben:zstd-jni in /drivers/java ([#779](https://github.com/mihkels/open-messaging-benchmark/issues/779)) ([6d76c2f](https://github.com/mihkels/open-messaging-benchmark/commit/6d76c2f4411a84723f05676c96417e3b0851fae3))
* bump com.google.errorprone:error_prone_core in / ([#771](https://github.com/mihkels/open-messaging-benchmark/issues/771)) ([9085635](https://github.com/mihkels/open-messaging-benchmark/commit/90856353e0a5f7543ae08002fc305f1ece819795))
* bump com.puppycrawl.tools:checkstyle from 14.4.0 to 14.5.0 ([#659](https://github.com/mihkels/open-messaging-benchmark/issues/659)) ([86eb628](https://github.com/mihkels/open-messaging-benchmark/commit/86eb628d22e033e0207f07a97d432c00420e30a2))
* Bump grpc.version from 1.85.1 to 1.86.0 ([#615](https://github.com/mihkels/open-messaging-benchmark/issues/615)) ([b402ee4](https://github.com/mihkels/open-messaging-benchmark/commit/b402ee47ace7f6be06a95c918d7c92d98a9d9f88))
* Bump io.javalin:javalin from 7.2.4 to 7.3.0 ([#612](https://github.com/mihkels/open-messaging-benchmark/issues/612)) ([969f691](https://github.com/mihkels/open-messaging-benchmark/commit/969f691e2ab7cb7777be41d20e7c699abcdf80ec))
* bump io.opentelemetry:opentelemetry-bom in /drivers/java ([#708](https://github.com/mihkels/open-messaging-benchmark/issues/708)) ([852b8c3](https://github.com/mihkels/open-messaging-benchmark/commit/852b8c3992c6b5bf37576b644897849f9c407142))
* bump maven from `3d8de45` to `6cf6dbf` in /docker in the base-images group across 1 directory ([#654](https://github.com/mihkels/open-messaging-benchmark/issues/654)) ([7372a9d](https://github.com/mihkels/open-messaging-benchmark/commit/7372a9d21a41071fd31bb42bce2e6dbfb6e56aab))
* bump mockito.junit.jupiter.version from 5.24.0 to 5.25.0 ([#656](https://github.com/mihkels/open-messaging-benchmark/issues/656)) ([13f9998](https://github.com/mihkels/open-messaging-benchmark/commit/13f9998da4f6be94be07155f7ab4023fbd8e182e))
* bump netty.version from 4.2.21.Final to 4.2.22.Final ([#687](https://github.com/mihkels/open-messaging-benchmark/issues/687)) ([971f077](https://github.com/mihkels/open-messaging-benchmark/commit/971f07764d7d91260a843f2e851395fcdad7e2c9))
* Bump org.apache.maven:maven-artifact from 3.10.1 to 3.10.2 ([#563](https://github.com/mihkels/open-messaging-benchmark/issues/563)) ([7033d9e](https://github.com/mihkels/open-messaging-benchmark/commit/7033d9e07610ba800667a032bed2273c868117cc))
* bump org.apache.maven:maven-artifact from 3.10.2 to 3.10.3 ([#685](https://github.com/mihkels/open-messaging-benchmark/issues/685)) ([7ede007](https://github.com/mihkels/open-messaging-benchmark/commit/7ede0072daac51a7424dd2c577a40354c3818b05))
* bump org.apache.maven.plugins:maven-failsafe-plugin in / ([#705](https://github.com/mihkels/open-messaging-benchmark/issues/705)) ([752785a](https://github.com/mihkels/open-messaging-benchmark/commit/752785a0063773f42e8d537e9b0f778941805498))
* bump org.apache.maven.plugins:maven-surefire-plugin in / ([#706](https://github.com/mihkels/open-messaging-benchmark/issues/706)) ([870668e](https://github.com/mihkels/open-messaging-benchmark/commit/870668ee7acdfe101c88e1df3bf4aa6b41fe3a2d))
* bump org.asynchttpclient:async-http-client from 3.0.14 to 3.0.15 ([#658](https://github.com/mihkels/open-messaging-benchmark/issues/658)) ([f0c178c](https://github.com/mihkels/open-messaging-benchmark/commit/f0c178c191fbb501893bf21373e22d5aa529ae0b))
* bump org.codehaus.mojo:flatten-maven-plugin from 1.10.0 to 1.10.1 ([#657](https://github.com/mihkels/open-messaging-benchmark/issues/657)) ([264c863](https://github.com/mihkels/open-messaging-benchmark/commit/264c8638f95807dfaceebe1f206a2e7ee5d5cd36))
* Bump org.codehaus.mojo:flatten-maven-plugin from 1.9.0 to 1.10.0 ([#611](https://github.com/mihkels/open-messaging-benchmark/issues/611)) ([d9d276e](https://github.com/mihkels/open-messaging-benchmark/commit/d9d276e0f1d3c2b4cbbbf395adfe91f940e504c2))
* bump org.pitest:pitest-maven in / ([#774](https://github.com/mihkels/open-messaging-benchmark/issues/774)) ([64f6579](https://github.com/mihkels/open-messaging-benchmark/commit/64f6579a34794d8bbe881bbf6e8035efb5780ee9))
* Bump redis.clients:jedis from 8.0.2 to 8.1.0 ([#609](https://github.com/mihkels/open-messaging-benchmark/issues/609)) ([b40af7c](https://github.com/mihkels/open-messaging-benchmark/commit/b40af7ccf6e63ccc059da466f37ac2b955f5c026))
* bump rust to 1.100 and alpine to 3.25, ref: [#788](https://github.com/mihkels/open-messaging-benchmark/issues/788) ([#772](https://github.com/mihkels/open-messaging-benchmark/issues/772)) ([4b24a2e](https://github.com/mihkels/open-messaging-benchmark/commit/4b24a2e22f6f8b0fc9bedce1bb0893c3db7a9337))
* bump serde-saphyr from 2.2.0 to 3.1.0 in /sdk/rust ([#773](https://github.com/mihkels/open-messaging-benchmark/issues/773)) ([2c062af](https://github.com/mihkels/open-messaging-benchmark/commit/2c062af12d3b9681203de5aacc0f63810e742a37))
* Bump the base-images group across 2 directories with 2 updates ([#613](https://github.com/mihkels/open-messaging-benchmark/issues/613)) ([94acc00](https://github.com/mihkels/open-messaging-benchmark/commit/94acc00a6583d5ed106ab963e0745415743d3dcf))
* bump tools.jackson.jaxrs:jackson-jaxrs-base in /sdk/java ([#785](https://github.com/mihkels/open-messaging-benchmark/issues/785)) ([6c0a299](https://github.com/mihkels/open-messaging-benchmark/commit/6c0a299802c7e004f40bab4d8cb46f5bf376b57d))

## [0.6.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.5.0...v0.6.0) (2026-11-20)


### ⚠ BREAKING CHANGES

* workload files with unknown keys, or that rely on missing topology, rate, duration or size fields defaulting to 0, now fail to load.

### Features

* per-partition skew telemetry and consumer rebalance events, ref: [#36](https://github.com/mihkels/open-messaging-benchmark/issues/36) ([#499](https://github.com/mihkels/open-messaging-benchmark/issues/499)) ([fb309ef](https://github.com/mihkels/open-messaging-benchmark/commit/fb309efb4bd959849a2f34295530e7f2d16a9d3c))
* serve the worker API over HTTP/2, ref: [#471](https://github.com/mihkels/open-messaging-benchmark/issues/471) ([#473](https://github.com/mihkels/open-messaging-benchmark/issues/473)) ([0d427c0](https://github.com/mihkels/open-messaging-benchmark/commit/0d427c0e51ecfd3f8290e17a442b400d5674df1a))
* support message headers in BenchmarkProducer ([#492](https://github.com/mihkels/open-messaging-benchmark/issues/492)) ([067aed1](https://github.com/mihkels/open-messaging-benchmark/commit/067aed1eb9ed387cdd8280123e45290b0b440c71))
* validate workload and driver YAML against generated JSON Schemas, ref: [#228](https://github.com/mihkels/open-messaging-benchmark/issues/228) ([#493](https://github.com/mihkels/open-messaging-benchmark/issues/493)) ([525766c](https://github.com/mihkels/open-messaging-benchmark/commit/525766cbd3c8214e86d40e21fa073dae1ce4d329))


### Bug Fixes

* check every module with NullAway in JSpecify mode and drop avoidable nulls, ref: [#484](https://github.com/mihkels/open-messaging-benchmark/issues/484) ([#486](https://github.com/mihkels/open-messaging-benchmark/issues/486)) ([57328c2](https://github.com/mihkels/open-messaging-benchmark/commit/57328c2f3a1ee52bd598dac8198fe36a4b51277c))
* run e2e against the current-version distribution tarball, ref: [#480](https://github.com/mihkels/open-messaging-benchmark/issues/480) ([#481](https://github.com/mihkels/open-messaging-benchmark/issues/481)) ([97ce9ea](https://github.com/mihkels/open-messaging-benchmark/commit/97ce9ea3089ee37060f6c3ee41e49c65510496a9))


### Performance

* run driver consumer poll loops on virtual threads, ref: [#485](https://github.com/mihkels/open-messaging-benchmark/issues/485) ([#489](https://github.com/mihkels/open-messaging-benchmark/issues/489)) ([b32eb3b](https://github.com/mihkels/open-messaging-benchmark/commit/b32eb3bb04d436bf1df2c0f76fecc5fad0ae0107))


### Refactoring

* adopt post-Java-8 idioms where they simplify code, ref: [#476](https://github.com/mihkels/open-messaging-benchmark/issues/476) ([#478](https://github.com/mihkels/open-messaging-benchmark/issues/478)) ([63e8822](https://github.com/mihkels/open-messaging-benchmark/commit/63e8822151f34e9681e2b00a483200a27f34d5b9))
* replace trivial Guava and Commons calls with core Java, ref: [#487](https://github.com/mihkels/open-messaging-benchmark/issues/487) ([#488](https://github.com/mihkels/open-messaging-benchmark/issues/488)) ([f22df19](https://github.com/mihkels/open-messaging-benchmark/commit/f22df1906591092bd033182be27911c01db6e200))
* simplify duplicated plumbing and dead code, ref: [#490](https://github.com/mihkels/open-messaging-benchmark/issues/490) ([#491](https://github.com/mihkels/open-messaging-benchmark/issues/491)) ([78c7250](https://github.com/mihkels/open-messaging-benchmark/commit/78c7250127cb2adfbcb7061b8c60d3645f8d2552))


### Documentation

* add ADR for per-partition skew telemetry, ref: [#36](https://github.com/mihkels/open-messaging-benchmark/issues/36) ([#495](https://github.com/mihkels/open-messaging-benchmark/issues/495)) ([06079f3](https://github.com/mihkels/open-messaging-benchmark/commit/06079f3488594f3895886ac0ef52334d1d5787df))
* document latest-only tarball policy and older versions, ref: [#113](https://github.com/mihkels/open-messaging-benchmark/issues/113) ([#498](https://github.com/mihkels/open-messaging-benchmark/issues/498)) ([5368e83](https://github.com/mihkels/open-messaging-benchmark/commit/5368e83c239e7822754893be33891d0baadd3d5c))
* fix stale version references and quickstart/distribution gaps ([#496](https://github.com/mihkels/open-messaging-benchmark/issues/496)) ([188d254](https://github.com/mihkels/open-messaging-benchmark/commit/188d25470433c66232e9f743b4b2f888a97408e4))


### Dependencies

* bump micrometer, netty, errorprone and driver clients, ref: [#475](https://github.com/mihkels/open-messaging-benchmark/issues/475) ([#477](https://github.com/mihkels/open-messaging-benchmark/issues/477)) ([e7763cb](https://github.com/mihkels/open-messaging-benchmark/commit/e7763cb5aa25d5c6c1f69b6085fc711bd6c6f03e))
* pin stale transitive libraries in legacy drivers, ref: [#475](https://github.com/mihkels/open-messaging-benchmark/issues/475) ([#479](https://github.com/mihkels/open-messaging-benchmark/issues/479)) ([6af4ed2](https://github.com/mihkels/open-messaging-benchmark/commit/6af4ed2004292ddf0cafa25fbe256a47acd45c0c))

## [0.5.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.4.0...v0.5.0) (2026-11-18)


### ⚠ BREAKING CHANGES

* the distribution tarball and source tree no longer contain driver-*/deploy. Use the Docker images or the Helm chart until the new deployment repository lands.
* benchmark-worker on the default 0.0.0.0 bind exits unless a token is configured or --insecure-no-auth is passed, and the Helm chart default workers.auth.enabled is now true.

### Features

* add built-in run checks, ref: [#238](https://github.com/mihkels/open-messaging-benchmark/issues/238) ([#397](https://github.com/mihkels/open-messaging-benchmark/issues/397)) ([120e1a1](https://github.com/mihkels/open-messaging-benchmark/commit/120e1a16df1eb44c3c21c98cec9c2ba58ef2974e))
* add result validity verdict and --fail-on-invalid, ref: [#239](https://github.com/mihkels/open-messaging-benchmark/issues/239) ([#398](https://github.com/mihkels/open-messaging-benchmark/issues/398)) ([0da463b](https://github.com/mihkels/open-messaging-benchmark/commit/0da463bcc7044adf6c8fa5c0391e2197c6be6de9))
* add worker /health endpoint and coordinator watchdog, ref: [#381](https://github.com/mihkels/open-messaging-benchmark/issues/381) ([#394](https://github.com/mihkels/open-messaging-benchmark/issues/394)) ([79457ea](https://github.com/mihkels/open-messaging-benchmark/commit/79457eacd9d8d9ffdc2b02ee412bbe8ec109106a))
* add Zipfian key distributor ([#339](https://github.com/mihkels/open-messaging-benchmark/issues/339)) ([8c8dd4c](https://github.com/mihkels/open-messaging-benchmark/commit/8c8dd4c0d5205c9b273c5522f0c3c6cc8ee21e40))
* attach SBOM and SLSA provenance attestations to images, chart and tarball, ref: [#231](https://github.com/mihkels/open-messaging-benchmark/issues/231) ([#453](https://github.com/mihkels/open-messaging-benchmark/issues/453)) ([1056a68](https://github.com/mihkels/open-messaging-benchmark/commit/1056a68d59f249b66d5efd9a1ece77556d026f41))
* detect load-generator saturation and record rate-probe decisions, ref: [#47](https://github.com/mihkels/open-messaging-benchmark/issues/47) ([#401](https://github.com/mihkels/open-messaging-benchmark/issues/401)) ([5d29129](https://github.com/mihkels/open-messaging-benchmark/commit/5d29129bf6371411cebf75bf8ee7bdf6bbe2cd74))
* detect lost, duplicated and reordered messages with verifyDelivery, ref: [#224](https://github.com/mihkels/open-messaging-benchmark/issues/224) ([#402](https://github.com/mihkels/open-messaging-benchmark/issues/402)) ([b0177e7](https://github.com/mihkels/open-messaging-benchmark/commit/b0177e72f8cd2ce82dfceacb2362da1792ad3fe3))
* detect stalls in backlog build and drain loops, ref: [#380](https://github.com/mihkels/open-messaging-benchmark/issues/380) ([#392](https://github.com/mihkels/open-messaging-benchmark/issues/392)) ([9fcd151](https://github.com/mihkels/open-messaging-benchmark/commit/9fcd151ecdfd80b6db2d2c735e28621efba1c447))
* discover workers via headless-service DNS, ref: [#41](https://github.com/mihkels/open-messaging-benchmark/issues/41) ([#376](https://github.com/mihkels/open-messaging-benchmark/issues/376)) ([7cecfba](https://github.com/mihkels/open-messaging-benchmark/commit/7cecfba6c8a2d9650366987d793fd326215396ea))
* generate payloads with a target compression ratio ([#37](https://github.com/mihkels/open-messaging-benchmark/issues/37)) ([#347](https://github.com/mihkels/open-messaging-benchmark/issues/347)) ([c4a4460](https://github.com/mihkels/open-messaging-benchmark/commit/c4a4460c5640c14670edd780bd6411bb95bbfc83))
* log per-worker counters when a worker stalls or times out, ref: [#377](https://github.com/mihkels/open-messaging-benchmark/issues/377) ([#388](https://github.com/mihkels/open-messaging-benchmark/issues/388)) ([f652b77](https://github.com/mihkels/open-messaging-benchmark/commit/f652b7794ea991011f2c3c8ffad03fab908504b0))
* make worker request and stop timeouts configurable, ref: [#378](https://github.com/mihkels/open-messaging-benchmark/issues/378) ([#387](https://github.com/mihkels/open-messaging-benchmark/issues/387)) ([cab1470](https://github.com/mihkels/open-messaging-benchmark/commit/cab147083f5b3ee01969926fa3a493f17bb8bc70))
* measure worker clock offset and flag unreliable end-to-end latency, ref: [#225](https://github.com/mihkels/open-messaging-benchmark/issues/225) ([#399](https://github.com/mihkels/open-messaging-benchmark/issues/399)) ([0e21f20](https://github.com/mihkels/open-messaging-benchmark/commit/0e21f202d3fdb1a2af38494587920eb874f05d17))
* mid-run consumer pause and drain phase ([#345](https://github.com/mihkels/open-messaging-benchmark/issues/345)) ([c70c51e](https://github.com/mihkels/open-messaging-benchmark/commit/c70c51eeb2cef4986ac0dee52bcab4adf8a8707a))
* multi-stage rate profiles in workloads ([#342](https://github.com/mihkels/open-messaging-benchmark/issues/342)) ([163952d](https://github.com/mihkels/open-messaging-benchmark/commit/163952d0cb8e982b067f55a82cff6e49011dbb08))
* optional OTLP metrics export from workers, ref: [#42](https://github.com/mihkels/open-messaging-benchmark/issues/42) ([#384](https://github.com/mihkels/open-messaging-benchmark/issues/384)) ([1dd2e8f](https://github.com/mihkels/open-messaging-benchmark/commit/1dd2e8fb294fec9a51290caaa9a414e7d2e6e443))
* optional TLS for the worker HTTP API, ref: [#217](https://github.com/mihkels/open-messaging-benchmark/issues/217) ([#447](https://github.com/mihkels/open-messaging-benchmark/issues/447)) ([a3743cd](https://github.com/mihkels/open-messaging-benchmark/commit/a3743cd3cd59b44e7299e0a8eead89cfcbef7f10))
* provision Grafana dashboard and tag worker metrics with workload, ref: [#45](https://github.com/mihkels/open-messaging-benchmark/issues/45) ([#469](https://github.com/mihkels/open-messaging-benchmark/issues/469)) ([dcde6e4](https://github.com/mihkels/open-messaging-benchmark/commit/dcde6e40539018418624378ca830ad5d6f51fe7d))
* record the reason for producer send errors, ref: [#379](https://github.com/mihkels/open-messaging-benchmark/issues/379) ([#389](https://github.com/mihkels/open-messaging-benchmark/issues/389)) ([4f25ed7](https://github.com/mihkels/open-messaging-benchmark/commit/4f25ed71cd5a67499b73dc88d3982b0107847105))
* repeat runs and report run-to-run variance with --repeat, ref: [#226](https://github.com/mihkels/open-messaging-benchmark/issues/226) ([#400](https://github.com/mihkels/open-messaging-benchmark/issues/400)) ([1125bcd](https://github.com/mihkels/open-messaging-benchmark/commit/1125bcde715bd35300f22099f74d35f81e2e2040))
* require a worker token on non-loopback binds, ref: [#421](https://github.com/mihkels/open-messaging-benchmark/issues/421) ([#440](https://github.com/mihkels/open-messaging-benchmark/issues/440)) ([ec30c42](https://github.com/mihkels/open-messaging-benchmark/commit/ec30c42e0fea4d47d9359a2f5cd2ac8152fe0fb1))
* retry a failed workload with --retries, ref: [#382](https://github.com/mihkels/open-messaging-benchmark/issues/382) ([#393](https://github.com/mihkels/open-messaging-benchmark/issues/393)) ([08ff007](https://github.com/mihkels/open-messaging-benchmark/commit/08ff00786eba9ea6e3bfc43c45c212afcb8ab8bd))


### Bug Fixes

* address Zipfian key distributor review findings, ref: [#343](https://github.com/mihkels/open-messaging-benchmark/issues/343) ([#344](https://github.com/mihkels/open-messaging-benchmark/issues/344)) ([5e15c29](https://github.com/mihkels/open-messaging-benchmark/commit/5e15c298bff3ec524f69c261d6fb9932e162e6bb))
* allow a fixed Helm worker auth token for GitOps renders ([#362](https://github.com/mihkels/open-messaging-benchmark/issues/362)) ([0a40cd5](https://github.com/mihkels/open-messaging-benchmark/commit/0a40cd5d2dc56839a17f977ef858168b2735898a)), closes [#352](https://github.com/mihkels/open-messaging-benchmark/issues/352)
* block local file reads through BookKeeper, Pulsar and JMS driver configs, ref: [#449](https://github.com/mihkels/open-messaging-benchmark/issues/449) ([#450](https://github.com/mihkels/open-messaging-benchmark/issues/450)) ([a8f2dae](https://github.com/mihkels/open-messaging-benchmark/commit/a8f2dae2fb9c7e890831f245b5f926b7dbd692dd))
* build KoP's Pulsar producer with the Pulsar driver settings, ref: [#427](https://github.com/mihkels/open-messaging-benchmark/issues/427) ([#461](https://github.com/mihkels/open-messaging-benchmark/issues/461)) ([cdfcc0e](https://github.com/mihkels/open-messaging-benchmark/commit/cdfcc0ed7e2169c955a64a2c24c6744cd9c0de58))
* carry the NATS publish timestamp in a header so delivery stamps survive, ref: [#418](https://github.com/mihkels/open-messaging-benchmark/issues/418) ([#462](https://github.com/mihkels/open-messaging-benchmark/issues/462)) ([2f6c44a](https://github.com/mihkels/open-messaging-benchmark/commit/2f6c44a6992980993fab5d382fc77316e17ddcbe))
* clear new SonarCloud findings, ref: [#406](https://github.com/mihkels/open-messaging-benchmark/issues/406) ([#407](https://github.com/mihkels/open-messaging-benchmark/issues/407)) ([c5a1a3e](https://github.com/mihkels/open-messaging-benchmark/commit/c5a1a3e69ca15b589aa56ff6bbeb13a4f9b37532))
* close SecretRedaction gaps for keystore keys, user info, tokens and YAML lists, ref: [#433](https://github.com/mihkels/open-messaging-benchmark/issues/433) ([#446](https://github.com/mihkels/open-messaging-benchmark/issues/446)) ([c139db7](https://github.com/mihkels/open-messaging-benchmark/commit/c139db73db2bd599638120857834809961b28d80))
* count MQTT messages without a publish timestamp but record no latency, ref: [#422](https://github.com/mihkels/open-messaging-benchmark/issues/422) ([#459](https://github.com/mihkels/open-messaging-benchmark/issues/459)) ([3ef3608](https://github.com/mihkels/open-messaging-benchmark/commit/3ef3608bd75d19fec2dafaaa77ba05fb6ffe9e51))
* create the result directory at startup and fail fast ([#439](https://github.com/mihkels/open-messaging-benchmark/issues/439)) ([8dd9935](https://github.com/mihkels/open-messaging-benchmark/commit/8dd9935b94a67d5cff37a318734d433d855414b9))
* disable Kafka config providers in driver JVMs, ref: [#420](https://github.com/mihkels/open-messaging-benchmark/issues/420) ([#441](https://github.com/mihkels/open-messaging-benchmark/issues/441)) ([390ca47](https://github.com/mihkels/open-messaging-benchmark/commit/390ca4726f1c70ca84ce06ca90330f457e33f2c5))
* enable TLS for MQTT ssl://, tls:// and mqtts:// server URIs, ref: [#451](https://github.com/mihkels/open-messaging-benchmark/issues/451) ([#452](https://github.com/mihkels/open-messaging-benchmark/issues/452)) ([cfc307f](https://github.com/mihkels/open-messaging-benchmark/commit/cfc307ff946163ee8978bdec33078699e4e9ed2a))
* escape line breaks in the driver argfile and reject repeated file flags, ref: [#424](https://github.com/mihkels/open-messaging-benchmark/issues/424) ([#442](https://github.com/mihkels/open-messaging-benchmark/issues/442)) ([153e618](https://github.com/mihkels/open-messaging-benchmark/commit/153e6180fd802cc90edd3f05e7ec65939601d08b))
* escape run labels in HTML report tooltips, ref: [#426](https://github.com/mihkels/open-messaging-benchmark/issues/426) ([#443](https://github.com/mihkels/open-messaging-benchmark/issues/443)) ([fff8f1a](https://github.com/mihkels/open-messaging-benchmark/commit/fff8f1a80ff49f787fdc7467ed275f4fe7d4c03a))
* fail fast when RocketMQ5 delay messages have no delay time ([#365](https://github.com/mihkels/open-messaging-benchmark/issues/365)) ([c001c16](https://github.com/mihkels/open-messaging-benchmark/commit/c001c16b924b037414066e5e45427ef6f221d1d0)), closes [#355](https://github.com/mihkels/open-messaging-benchmark/issues/355)
* fail image build when apt indexes cannot be fetched, ref: [#340](https://github.com/mihkels/open-messaging-benchmark/issues/340) ([#341](https://github.com/mihkels/open-messaging-benchmark/issues/341)) ([5c5c419](https://github.com/mihkels/open-messaging-benchmark/commit/5c5c419668a264f2c506fe996ab6cc3a996cb946))
* give Helm workers room for both JVMs ([#360](https://github.com/mihkels/open-messaging-benchmark/issues/360)) ([b05350a](https://github.com/mihkels/open-messaging-benchmark/commit/b05350afc01cc6183669156cb7d0a539bfc713dc)), closes [#351](https://github.com/mihkels/open-messaging-benchmark/issues/351)
* judge lost and duplicated thresholds on the worst repetition with --repeat, ref: [#413](https://github.com/mihkels/open-messaging-benchmark/issues/413) ([#457](https://github.com/mihkels/open-messaging-benchmark/issues/457)) ([65597aa](https://github.com/mihkels/open-messaging-benchmark/commit/65597aa33f13b2bff6735edad1458627064800de))
* keep the max-rate probe above 0 and count receive backlog per subscription, ref: [#414](https://github.com/mihkels/open-messaging-benchmark/issues/414), [#415](https://github.com/mihkels/open-messaging-benchmark/issues/415) ([#456](https://github.com/mihkels/open-messaging-benchmark/issues/456)) ([ce5e161](https://github.com/mihkels/open-messaging-benchmark/commit/ce5e16109d45b47932db186494dd4c5aaab11e6b))
* keep the worker responsive and its metrics up under load, ref: [#411](https://github.com/mihkels/open-messaging-benchmark/issues/411) ([#465](https://github.com/mihkels/open-messaging-benchmark/issues/465)) ([7e7230a](https://github.com/mihkels/open-messaging-benchmark/commit/7e7230a1da9d26fd7a59e8d76d9ec9e922468c9a))
* leave warm-up traffic out of summary totals and send-error reasons, ref: [#412](https://github.com/mihkels/open-messaging-benchmark/issues/412) ([#458](https://github.com/mihkels/open-messaging-benchmark/issues/458)) ([a734a18](https://github.com/mihkels/open-messaging-benchmark/commit/a734a18d1eb382a99130ffe57140eab604c9bd15))
* let the NATS driver reconnect without a limit ([#361](https://github.com/mihkels/open-messaging-benchmark/issues/361)) ([e5f92e1](https://github.com/mihkels/open-messaging-benchmark/commit/e5f92e10822f95c35fa1ec24d3a260ba2f575377)), closes [#353](https://github.com/mihkels/open-messaging-benchmark/issues/353)
* make NSQ ports configurable and default MQTT to 1883 ([#368](https://github.com/mihkels/open-messaging-benchmark/issues/368)) ([64ef1d5](https://github.com/mihkels/open-messaging-benchmark/commit/64ef1d55636199731feafaeb10bb462ea4ddefc0)), closes [#354](https://github.com/mihkels/open-messaging-benchmark/issues/354)
* measure backlogGrowth per subscription, ref: [#416](https://github.com/mihkels/open-messaging-benchmark/issues/416) ([#454](https://github.com/mihkels/open-messaging-benchmark/issues/454)) ([8fa33f3](https://github.com/mihkels/open-messaging-benchmark/commit/8fa33f3933972f6a985443b5845268e1eea3e4cd))
* reject consumerPerSubscription &gt; 1 on the JMS 1.x path, ref: [#419](https://github.com/mihkels/open-messaging-benchmark/issues/419) ([#460](https://github.com/mihkels/open-messaging-benchmark/issues/460)) ([9a6d014](https://github.com/mihkels/open-messaging-benchmark/commit/9a6d0141ccdfd0de0616e2f02e19cc2e37d06962))
* reject generated workloads with duplicate names ([#366](https://github.com/mihkels/open-messaging-benchmark/issues/366)) ([e383e8f](https://github.com/mihkels/open-messaging-benchmark/commit/e383e8f6abc9d9680144c1327aa91530bcbb795a)), closes [#358](https://github.com/mihkels/open-messaging-benchmark/issues/358)
* reject Origin headers and rebinding hosts on the worker API, ref: [#423](https://github.com/mihkels/open-messaging-benchmark/issues/423) ([#444](https://github.com/mihkels/open-messaging-benchmark/issues/444)) ([2394696](https://github.com/mihkels/open-messaging-benchmark/commit/2394696f75673341b7ae3c10b2a8dbb3d7f762f9))
* results misread by --csv, diff and duplicate workload names ([#445](https://github.com/mihkels/open-messaging-benchmark/issues/445)) ([ce5e207](https://github.com/mihkels/open-messaging-benchmark/commit/ce5e2077cc617b7158f1d1de47fdf5957d87a5db))
* retry release image signing, ref: [#336](https://github.com/mihkels/open-messaging-benchmark/issues/336) ([#337](https://github.com/mihkels/open-messaging-benchmark/issues/337)) ([5663fbf](https://github.com/mihkels/open-messaging-benchmark/commit/5663fbfaebe6078fdbe90792a164df2acf2a0087))
* split distributed publish rate by producer, not by worker, ref: [#417](https://github.com/mihkels/open-messaging-benchmark/issues/417) ([#455](https://github.com/mihkels/open-messaging-benchmark/issues/455)) ([275fb9e](https://github.com/mihkels/open-messaging-benchmark/commit/275fb9e87bedacd7aadf18fe97195acdeece7cbf))
* stop NSQ socket registration as soon as consumer close starts, ref: [#395](https://github.com/mihkels/open-messaging-benchmark/issues/395) ([#396](https://github.com/mihkels/open-messaging-benchmark/issues/396)) ([d2348bc](https://github.com/mihkels/open-messaging-benchmark/commit/d2348bc1b91dcddd42a21de3b4b62121f84234da))
* warn when Pravega runs cannot measure end-to-end latency ([#363](https://github.com/mihkels/open-messaging-benchmark/issues/363)) ([f876b7c](https://github.com/mihkels/open-messaging-benchmark/commit/f876b7c0c4708117468782506193c8c52dce8c99)), closes [#356](https://github.com/mihkels/open-messaging-benchmark/issues/356)


### Refactoring

* remove legacy driver deploy assets, ref: [#114](https://github.com/mihkels/open-messaging-benchmark/issues/114) ([#448](https://github.com/mihkels/open-messaging-benchmark/issues/448)) ([50d5aac](https://github.com/mihkels/open-messaging-benchmark/commit/50d5aaccf55e1c39e08d13ef6c888aee0e4c7db4))
* share one launcher between bin/benchmark and bin/benchmark-worker ([#364](https://github.com/mihkels/open-messaging-benchmark/issues/364)) ([dd3fb44](https://github.com/mihkels/open-messaging-benchmark/commit/dd3fb440dc57f08b82d447111ac7a5252eb836ba))


### Documentation

* explain NATS Streaming end-to-end latency uses the server timestamp ([#367](https://github.com/mihkels/open-messaging-benchmark/issues/367)) ([bc2e838](https://github.com/mihkels/open-messaging-benchmark/commit/bc2e838a2389df4bf570792ebec6d8781f70007a)), closes [#357](https://github.com/mihkels/open-messaging-benchmark/issues/357)
* move the site to Zensical and add a blog, ref: [#369](https://github.com/mihkels/open-messaging-benchmark/issues/369) ([#370](https://github.com/mihkels/open-messaging-benchmark/issues/370)) ([135b999](https://github.com/mihkels/open-messaging-benchmark/commit/135b999811e6df43eb237bf94d8b6051ef42ac80))


### Dependencies

* Bump com.fasterxml.jackson.core:jackson-annotations ([#374](https://github.com/mihkels/open-messaging-benchmark/issues/374)) ([51b2e75](https://github.com/mihkels/open-messaging-benchmark/commit/51b2e752628da9b17e11dd4986d9af3ae662bb5c))
* Bump com.github.luben:zstd-jni from 1.5.7-25 to 1.5.7-26 ([#373](https://github.com/mihkels/open-messaging-benchmark/issues/373)) ([5e11b6e](https://github.com/mihkels/open-messaging-benchmark/commit/5e11b6eaf9ff6870c1a8e530e197a98a086e94a8))
* Bump jackson.version from 3.2.4 to 3.3.0 ([#372](https://github.com/mihkels/open-messaging-benchmark/issues/372)) ([8a5f2fe](https://github.com/mihkels/open-messaging-benchmark/commit/8a5f2fe05676208bf0c3e60101107940a75d4418))
* Bump org.apache.commons:commons-lang3 from 3.21.0 to 3.22.0 ([#375](https://github.com/mihkels/open-messaging-benchmark/issues/375)) ([f1d97f8](https://github.com/mihkels/open-messaging-benchmark/commit/f1d97f8b807eb00ec7a6b79703c1582114348730))

## [0.4.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.3.0...v0.4.0) (2026-11-10)


### ⚠ BREAKING CHANGES

* the edge, edge-<driver> and sha-<commit> image tags are no longer updated. Use latest, latest-<driver> or a version tag. Existing edge tags stay on Docker Hub until removed by hand.
* workers reject POSTs without an application/json or application/yaml Content-Type, and /set-run-id and /initialize-driver-local take a JSON string body. Coordinators and workers from earlier releases do not interoperate with this one; upgrade every node of a cluster together.

### Features

* add benchmark-report diff command for A/B run comparison, ref: [#40](https://github.com/mihkels/open-messaging-benchmark/issues/40) ([#245](https://github.com/mihkels/open-messaging-benchmark/issues/245)) ([a068b45](https://github.com/mihkels/open-messaging-benchmark/commit/a068b45caa1040918db7d3255071f3801c40e78a))
* add worker --bind option and publish local-test ports on loopback ([#200](https://github.com/mihkels/open-messaging-benchmark/issues/200)) ([a2fc320](https://github.com/mihkels/open-messaging-benchmark/commit/a2fc32038911d002d8c0791c4c30a2bb995ebeae))
* interactive HTML benchmark report replacing create_charts.py ([#334](https://github.com/mihkels/open-messaging-benchmark/issues/334)) ([18214cb](https://github.com/mihkels/open-messaging-benchmark/commit/18214cbcbe9cccd4cf6788d4227ded5aa1bd1335))
* optional bearer token authentication for the worker HTTP API ([#203](https://github.com/mihkels/open-messaging-benchmark/issues/203)) ([5ee9b2b](https://github.com/mihkels/open-messaging-benchmark/commit/5ee9b2bce228825f763a71e221c68d7f1b715611))
* optional JSON logging and explicit run phases ([#48](https://github.com/mihkels/open-messaging-benchmark/issues/48)) ([#335](https://github.com/mihkels/open-messaging-benchmark/issues/335)) ([5507558](https://github.com/mihkels/open-messaging-benchmark/commit/55075582cb3e7303cee62d4a6d88e03a39157b22))


### Bug Fixes

* apply publish-rate changes to running producer tasks, ref: [#266](https://github.com/mihkels/open-messaging-benchmark/issues/266) ([#267](https://github.com/mihkels/open-messaging-benchmark/issues/267)) ([180e4cc](https://github.com/mihkels/open-messaging-benchmark/commit/180e4cc0bca44d8754247fabf5aa83fba661ad33))
* authenticate the supervisor-to-driver-process channel ([#208](https://github.com/mihkels/open-messaging-benchmark/issues/208)) ([a0c05b4](https://github.com/mihkels/open-messaging-benchmark/commit/a0c05b48175594db5d9e91a3444ef521439c56e9))
* complete Pravega transactional sends only after commit ([#308](https://github.com/mihkels/open-messaging-benchmark/issues/308)) ([c5ce052](https://github.com/mihkels/open-messaging-benchmark/commit/c5ce052e437fc3c4d86e7d5dc347915e5aea5f6d))
* create exactly the requested number of RocketMQ queues, on masters only ([#312](https://github.com/mihkels/open-messaging-benchmark/issues/312)) ([c94c2ad](https://github.com/mihkels/open-messaging-benchmark/commit/c94c2add125d240b287a3b713259196cbc38e3fb))
* keep broker credentials out of RabbitMQ topic names and DistributedLog errors ([#316](https://github.com/mihkels/open-messaging-benchmark/issues/316)) ([8f2c8f0](https://github.com/mihkels/open-messaging-benchmark/commit/8f2c8f0e5699ac09c461a149c8d1c587a5192bd5)), closes [#303](https://github.com/mihkels/open-messaging-benchmark/issues/303)
* keep results safe on empty publishes, --output, CSV export and diff identity ([#313](https://github.com/mihkels/open-messaging-benchmark/issues/313)) ([ca3ece4](https://github.com/mihkels/open-messaging-benchmark/commit/ca3ece4b380cedeb3a8722526f766c3332af8733))
* let Artemis consumers share a subscription and reject unsupported DistributedLog layouts ([#314](https://github.com/mihkels/open-messaging-benchmark/issues/314)) ([d86d83b](https://github.com/mihkels/open-messaging-benchmark/commit/d86d83b86e87c6c55830c4ad2ab5120d9838e3c5))
* long-run driver stability for Redis, NSQ, MQTT and Kafka ([#311](https://github.com/mihkels/open-messaging-benchmark/issues/311)) ([5532020](https://github.com/mihkels/open-messaging-benchmark/commit/5532020d1658c78040875139f071fff0e1d4a6b0))
* pin Pulsar client to 4.2.5 so JMS on Pulsar starts again ([#327](https://github.com/mihkels/open-messaging-benchmark/issues/327)) ([d5de56e](https://github.com/mihkels/open-messaging-benchmark/commit/d5de56edb8c3459af6d54ef0e8c214f968e7168c)), closes [#325](https://github.com/mihkels/open-messaging-benchmark/issues/325)
* record RabbitMQ latency in milliseconds and keep 0 ms end-to-end samples ([#310](https://github.com/mihkels/open-messaging-benchmark/issues/310)) ([5eedc5b](https://github.com/mihkels/open-messaging-benchmark/commit/5eedc5b0d3b08cafc1379278638dd7415f13c5f1))
* record worker latency histograms with 4 significant digits ([#328](https://github.com/mihkels/open-messaging-benchmark/issues/328)) ([932b0eb](https://github.com/mihkels/open-messaging-benchmark/commit/932b0ebb8be9fcb173d67a21dadff15b43f9c742)), closes [#326](https://github.com/mihkels/open-messaging-benchmark/issues/326)
* redact config keys that end in pass or pwd, such as redisPass ([#265](https://github.com/mihkels/open-messaging-benchmark/issues/265)) ([6db0e08](https://github.com/mihkels/open-messaging-benchmark/commit/6db0e080348318de57c4e37c425c8742cd3fc4a3)), closes [#254](https://github.com/mihkels/open-messaging-benchmark/issues/254)
* redact credentials in driver config logs and result files ([#202](https://github.com/mihkels/open-messaging-benchmark/issues/202)) ([ac50649](https://github.com/mihkels/open-messaging-benchmark/commit/ac506492712fb9673967579625bcced42b0edf6d))
* reject cross-site simple POSTs to the worker HTTP API ([#199](https://github.com/mihkels/open-messaging-benchmark/issues/199)) ([3d5a13e](https://github.com/mihkels/open-messaging-benchmark/commit/3d5a13e1ae08294db015e8790fdc09eeee27e6f2)), closes [#189](https://github.com/mihkels/open-messaging-benchmark/issues/189)
* stop a blocked Pulsar send from hanging producer close ([#309](https://github.com/mihkels/open-messaging-benchmark/issues/309)) ([ec86d9c](https://github.com/mihkels/open-messaging-benchmark/commit/ec86d9c513ec14679356b205dcbd9e821ddff59a))
* type-check config-supplied class names before loading them ([#197](https://github.com/mihkels/open-messaging-benchmark/issues/197)) ([8e41310](https://github.com/mihkels/open-messaging-benchmark/commit/8e4131014e98d5b9d151b179eadb8cf3bb4951ad)), closes [#191](https://github.com/mihkels/open-messaging-benchmark/issues/191)
* write the Redis message key without the Optional wrapper ([#223](https://github.com/mihkels/open-messaging-benchmark/issues/223)) ([aff5adf](https://github.com/mihkels/open-messaging-benchmark/commit/aff5adfe5e3c437f45012a9f38bd5d937f4b6813)), closes [#206](https://github.com/mihkels/open-messaging-benchmark/issues/206)


### Performance

* cut per-send overhead in PublicationLifecycle and the Redis, NSQ and Kafka hot paths ([#307](https://github.com/mihkels/open-messaging-benchmark/issues/307)) ([909cd37](https://github.com/mihkels/open-messaging-benchmark/commit/909cd37a54bb529ad29f22f3fb35e3fb3a607a61))
* skip the progress lock on the RunCallbacks hot path unless a waiter can exist ([#315](https://github.com/mihkels/open-messaging-benchmark/issues/315)) ([4199f0e](https://github.com/mihkels/open-messaging-benchmark/commit/4199f0ee1f8841e462e02d6c92c9be7a2d31bfc2))


### Refactoring

* add PublicationLifecycle.publish and share producer lifecycle tests ([#271](https://github.com/mihkels/open-messaging-benchmark/issues/271)) ([c713204](https://github.com/mihkels/open-messaging-benchmark/commit/c713204914b5bb6a20d18cd6f003c44df6296adb)), closes [#256](https://github.com/mihkels/open-messaging-benchmark/issues/256)
* change the publish rate in the rate limiter instead of replacing MessageProducer ([#291](https://github.com/mihkels/open-messaging-benchmark/issues/291)) ([5a48148](https://github.com/mihkels/open-messaging-benchmark/commit/5a481488fd053923476e5f8f81405f01b6bfded0))
* consolidate driver-api close primitives and finish the producer close migrations ([#295](https://github.com/mihkels/open-messaging-benchmark/issues/295)) ([180a90e](https://github.com/mihkels/open-messaging-benchmark/commit/180a90eec719e2c8305e03d41804ec85204d76d5)), closes [#283](https://github.com/mihkels/open-messaging-benchmark/issues/283)
* drop BookKeeper stats adaptors, closeAfterFailure copies and unused helpers ([#318](https://github.com/mihkels/open-messaging-benchmark/issues/318)) ([b98826b](https://github.com/mihkels/open-messaging-benchmark/commit/b98826bffeac04630ab01b5726ddfb08adcf6d4a))
* finish the Failures migration in driver close paths ([#293](https://github.com/mihkels/open-messaging-benchmark/issues/293)) ([60041ce](https://github.com/mihkels/open-messaging-benchmark/commit/60041cee4c97d5327708832ac4566b8e64e604ef))
* log redacted driver config once in LocalWorker ([#275](https://github.com/mihkels/open-messaging-benchmark/issues/275)) ([11aaf5e](https://github.com/mihkels/open-messaging-benchmark/commit/11aaf5e77203457fffa4ae01f121626a799ca0f5)), closes [#258](https://github.com/mihkels/open-messaging-benchmark/issues/258)
* log ResultLog and PayloadFactory under their own class names ([#279](https://github.com/mihkels/open-messaging-benchmark/issues/279)) ([c2e80d8](https://github.com/mihkels/open-messaging-benchmark/commit/c2e80d8897dd5798eac1b520681f012c6db2e4f1)), closes [#278](https://github.com/mihkels/open-messaging-benchmark/issues/278)
* move Redis, NSQ, JMS-transaction and NATS producers onto PublicationLifecycle ([#276](https://github.com/mihkels/open-messaging-benchmark/issues/276)) ([653ccca](https://github.com/mihkels/open-messaging-benchmark/commit/653cccab6677064c3c54a5e45bca56d7fe664fc3)), closes [#257](https://github.com/mihkels/open-messaging-benchmark/issues/257)
* redact ResultMetadata driver config once and reuse SecretRedaction ([#270](https://github.com/mihkels/open-messaging-benchmark/issues/270)) ([3c72c41](https://github.com/mihkels/open-messaging-benchmark/commit/3c72c411c13ec457ef6758079076fbfe48186583)), closes [#259](https://github.com/mihkels/open-messaging-benchmark/issues/259)
* resolve SonarCloud findings left by [#311](https://github.com/mihkels/open-messaging-benchmark/issues/311) ([#320](https://github.com/mihkels/open-messaging-benchmark/issues/320)) ([344106e](https://github.com/mihkels/open-messaging-benchmark/commit/344106e9894cc07187b84c8d38ec62cfdb0f173e)), closes [#319](https://github.com/mihkels/open-messaging-benchmark/issues/319)
* resolve the open SonarCloud reliability and maintainability findings ([#281](https://github.com/mihkels/open-messaging-benchmark/issues/281)) ([eeea22c](https://github.com/mihkels/open-messaging-benchmark/commit/eeea22c01b4a49867677d0e427142796a10ae2c9))
* return threshold outcome instead of throwing and store pass as boolean ([#268](https://github.com/mihkels/open-messaging-benchmark/issues/268)) ([b3ac254](https://github.com/mihkels/open-messaging-benchmark/commit/b3ac2542502b4dcf6017321cd716e2e91a8dcdb6)), closes [#263](https://github.com/mihkels/open-messaging-benchmark/issues/263)
* reuse TestResult histogram codec and ObjectMappers in benchmark-report ([#272](https://github.com/mihkels/open-messaging-benchmark/issues/272)) ([320f288](https://github.com/mihkels/open-messaging-benchmark/commit/320f288c4c3ccdee651efb69d681d993a7b3e06e)), closes [#260](https://github.com/mihkels/open-messaging-benchmark/issues/260)
* scrape worker metrics through HttpWorkerClient and share token-file reading ([#274](https://github.com/mihkels/open-messaging-benchmark/issues/274)) ([cef78e5](https://github.com/mihkels/open-messaging-benchmark/commit/cef78e55e915f0786aa7b717364721b4fc2a9a48)), closes [#261](https://github.com/mihkels/open-messaging-benchmark/issues/261)
* share an immutable payload value between ProducerWorkAssignment and PayloadFactory ([#294](https://github.com/mihkels/open-messaging-benchmark/issues/294)) ([8ca627c](https://github.com/mihkels/open-messaging-benchmark/commit/8ca627c5ba557aa380833b72820216bcd732bf27)), closes [#286](https://github.com/mihkels/open-messaging-benchmark/issues/286)
* simplify NSQ consumer, Kafka topic creator, MQTT 5 driver and Redis consumer ([#277](https://github.com/mihkels/open-messaging-benchmark/issues/277)) ([238cf36](https://github.com/mihkels/open-messaging-benchmark/commit/238cf3613c66861f91dba354d42d1c39437c089f))
* small framework, tool and MQTT 5 simplifications ([#292](https://github.com/mihkels/open-messaging-benchmark/issues/292)) ([407c657](https://github.com/mihkels/open-messaging-benchmark/commit/407c65703ef11dcdab789493e98020af0f608ef7)), closes [#287](https://github.com/mihkels/open-messaging-benchmark/issues/287)
* use driver-api Failures instead of local failure aggregators ([#273](https://github.com/mihkels/open-messaging-benchmark/issues/273)) ([68eafc7](https://github.com/mihkels/open-messaging-benchmark/commit/68eafc7bbbc4db589fb488d6f582a212ba2c123c))


### Documentation

* add code of conduct and support guide, ref: [#212](https://github.com/mihkels/open-messaging-benchmark/issues/212) ([#243](https://github.com/mihkels/open-messaging-benchmark/issues/243)) ([d3054f9](https://github.com/mihkels/open-messaging-benchmark/commit/d3054f994185a3509768b81e83f1c4133567bcfa))
* add local quickstarts for every driver ([#324](https://github.com/mihkels/open-messaging-benchmark/issues/324)) ([977fa0c](https://github.com/mihkels/open-messaging-benchmark/commit/977fa0cb8fc62cbcc4d4649233be2aacb88339de))
* Avoid dependency formatting and repeat verification ([#289](https://github.com/mihkels/open-messaging-benchmark/issues/289)) ([0c6d897](https://github.com/mihkels/open-messaging-benchmark/commit/0c6d89715d7b0d99ec19217e2736d2e353f25048))
* refresh driver semantics and latency guidance ([#323](https://github.com/mihkels/open-messaging-benchmark/issues/323)) ([3c49f65](https://github.com/mihkels/open-messaging-benchmark/commit/3c49f652b6a9585eb77ea2cd08e856ac9e92293e))


### Dependencies

* Bump com.rabbitmq:amqp-client from 5.37.0 to 5.37.1 ([#330](https://github.com/mihkels/open-messaging-benchmark/issues/330)) ([fe22a56](https://github.com/mihkels/open-messaging-benchmark/commit/fe22a56061a5fc14d5ce725f410745cbaaad9895))
* Bump org.codehaus.mojo:flatten-maven-plugin from 1.8.0 to 1.9.0 ([#329](https://github.com/mihkels/open-messaging-benchmark/issues/329)) ([7313e5e](https://github.com/mihkels/open-messaging-benchmark/commit/7313e5e6f38c63afafd48415369dee786ea8406c))


### CI

* publish Docker images only on release tags ([#242](https://github.com/mihkels/open-messaging-benchmark/issues/242)) ([c8877df](https://github.com/mihkels/open-messaging-benchmark/commit/c8877df140a1355a4627ac81c73eccf1da600452))

## [0.3.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.2.0...v0.3.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* the NATS Streaming driverClass is now io.openmessaging.benchmark.driver.natsstreaming.NatsStreamingBenchmarkDriver. Driver YAML files that still use the old natsStreaming class name fail to resolve; update their driverClass.
* the NATS Streaming driverClass is now io.openmessaging.benchmark.driver.natsstreaming.NatsStreamingBenchmarkDriver. Driver YAML files that still use the old natsStreaming class name fail to resolve; update their driverClass.
* plugin bundles must declare `driverApiVersion: 2`. Bundles declaring version 1, including those built for 0.1.0 to 0.2.0, are rejected at discovery. Rebuild external plugins against the current driver-api (initialize takes io.micrometer.core.instrument.MeterRegistry), set driverApiVersion: 2 in plugin.yaml, and reinstall them on every worker.

### Features

* add declarative SLO threshold gates ([#130](https://github.com/mihkels/open-messaging-benchmark/issues/130)) ([9f8593f](https://github.com/mihkels/open-messaging-benchmark/commit/9f8593f6aa0022b14963bb7e0b391e7c8de30d94))
* bump driverApiVersion to 2 after the MeterRegistry SPI change ([#155](https://github.com/mihkels/open-messaging-benchmark/issues/155)) ([c4fb637](https://github.com/mihkels/open-messaging-benchmark/commit/c4fb63722c68ca290f8710f31d7721fc87cd647a)), closes [#108](https://github.com/mihkels/open-messaging-benchmark/issues/108)
* rename the natsStreaming driver package to natsstreaming ([#176](https://github.com/mihkels/open-messaging-benchmark/issues/176)) ([4d8d077](https://github.com/mihkels/open-messaging-benchmark/commit/4d8d077cea5953826ea3475caf2d33c2200b2463))


### Bug Fixes

* create temp files owner-only and run git from fixed paths ([#153](https://github.com/mihkels/open-messaging-benchmark/issues/153)) ([f8de36d](https://github.com/mihkels/open-messaging-benchmark/commit/f8de36dc69125d7e1e98781ba74d9a130186eed5))
* remove super-linear regex backtracking flagged by java:S8786 ([#157](https://github.com/mihkels/open-messaging-benchmark/issues/157)) ([5db1381](https://github.com/mihkels/open-messaging-benchmark/commit/5db1381aa0bf54de97c3fe84b26a11a02a8186a1)), closes [#140](https://github.com/mihkels/open-messaging-benchmark/issues/140)
* resolve remaining Sonar bug and correctness findings ([#171](https://github.com/mihkels/open-messaging-benchmark/issues/171)) ([71e453c](https://github.com/mihkels/open-messaging-benchmark/commit/71e453cdd08940a1e88bb1fdacbee618893b2b99)), closes [#167](https://github.com/mihkels/open-messaging-benchmark/issues/167)
* resolve SonarCloud bug and correctness findings ([#156](https://github.com/mihkels/open-messaging-benchmark/issues/156)) ([1ff7e4b](https://github.com/mihkels/open-messaging-benchmark/commit/1ff7e4b43380682f82cd90353bb9e3cb65fcd72f))


### Refactoring

* **drivers:** reduce cognitive complexity and nested try blocks ([#165](https://github.com/mihkels/open-messaging-benchmark/issues/165)) ([8c746d0](https://github.com/mihkels/open-messaging-benchmark/commit/8c746d0b18cb8d9108462ab246f23ad5f06b9ea8))
* move addDriverError into PluginRegistry.Discovery ([#166](https://github.com/mihkels/open-messaging-benchmark/issues/166)) ([b1fa7ba](https://github.com/mihkels/open-messaging-benchmark/commit/b1fa7bab22db54c7dd1978b710c0407e12aef6cc))
* move RocketMQ, RocketMQ 5 and MQTT producers onto PublicationLifecycle ([#184](https://github.com/mihkels/open-messaging-benchmark/issues/184)) ([d6f8f00](https://github.com/mihkels/open-messaging-benchmark/commit/d6f8f002ddb1369d9f583e28f623523bcf39920e))
* **nsq:** reduce cognitive complexity and nested try blocks ([#164](https://github.com/mihkels/open-messaging-benchmark/issues/164)) ([249a1b9](https://github.com/mihkels/open-messaging-benchmark/commit/249a1b9f0701dfa41f4da5c520d3a47cced971a9))
* **pravega,kafka:** reduce cognitive complexity ([#163](https://github.com/mihkels/open-messaging-benchmark/issues/163)) ([9b6c3fc](https://github.com/mihkels/open-messaging-benchmark/commit/9b6c3fc1b66afbeea2c9fb02ed75664d7c3eec12))
* record by-design Sonar findings in code ([#173](https://github.com/mihkels/open-messaging-benchmark/issues/173)) ([c313d8c](https://github.com/mihkels/open-messaging-benchmark/commit/c313d8c63b91e048eb15b4507c7d6182fdf309dc))
* reduce cognitive complexity in benchmark-framework and driver-api ([#162](https://github.com/mihkels/open-messaging-benchmark/issues/162)) ([d4e844f](https://github.com/mihkels/open-messaging-benchmark/commit/d4e844ff644f5c0d5299b6cbcc7e03edfe08e6db))
* resolve small Sonar code smells in production code ([#160](https://github.com/mihkels/open-messaging-benchmark/issues/160)) ([e673b5d](https://github.com/mihkels/open-messaging-benchmark/commit/e673b5d030588f9f2d818b77705bd82f423d72a5))
* use Java 22 unnamed variables for unused catch and resource vars ([#159](https://github.com/mihkels/open-messaging-benchmark/issues/159)) ([e4fca74](https://github.com/mihkels/open-messaging-benchmark/commit/e4fca7457d898c1510994c63e5347813e6781df6))
* use unnamed variables and record patterns ([#174](https://github.com/mihkels/open-messaging-benchmark/issues/174)) ([f307d42](https://github.com/mihkels/open-messaging-benchmark/commit/f307d424d3045c38589df77bf0593522010bd9ad))


### Documentation

* redesign homepage spacing and visual system ([#142](https://github.com/mihkels/open-messaging-benchmark/issues/142)) ([6cdc0c7](https://github.com/mihkels/open-messaging-benchmark/commit/6cdc0c7e997da9a94acbb2f3330f65bf65f9f824)), closes [#141](https://github.com/mihkels/open-messaging-benchmark/issues/141)


### Dependencies

* Bump bytebuddy.version from 1.18.16 to 1.18.17 ([#133](https://github.com/mihkels/open-messaging-benchmark/issues/133)) ([20755f5](https://github.com/mihkels/open-messaging-benchmark/commit/20755f5f64050d1d3caa0c73a6e45670399a16d1))
* Bump com.diffplug.spotless:spotless-maven-plugin from 3.10.4 to 3.11.0 ([#136](https://github.com/mihkels/open-messaging-benchmark/issues/136)) ([9cbdfa8](https://github.com/mihkels/open-messaging-benchmark/commit/9cbdfa8881945c1549d020b9a1bf720e45309aa5))
* Bump com.google.guava:guava from 33.7.2-jre to 33.8.0-jre ([#135](https://github.com/mihkels/open-messaging-benchmark/issues/135)) ([acae2b4](https://github.com/mihkels/open-messaging-benchmark/commit/acae2b4dd0962a4f98e68a96e0f05aef746ab64f))
* Bump com.hivemq:hivemq-mqtt-client from 1.4.1 to 1.4.2 ([#134](https://github.com/mihkels/open-messaging-benchmark/issues/134)) ([7ede9c5](https://github.com/mihkels/open-messaging-benchmark/commit/7ede9c58c495ad74d17ebaf41ccf5794a7776ba1))
* Bump io.netty:netty-bom from 4.2.19.Final to 4.2.20.Final ([#132](https://github.com/mihkels/open-messaging-benchmark/issues/132)) ([99b0f71](https://github.com/mihkels/open-messaging-benchmark/commit/99b0f71c1a5ba78637b3d9ea7e49facc893ac60b))
* Bump maven in /docker in the base-images group across 1 directory ([#131](https://github.com/mihkels/open-messaging-benchmark/issues/131)) ([6e76864](https://github.com/mihkels/open-messaging-benchmark/commit/6e768646cf1332ea9cf47c6ae94d83aa29e7e3e0))

## [0.2.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.1.3...v0.2.0) (2026-11-06)


### Features

* add versioned result metadata, summaries, and optional histograms ([#124](https://github.com/mihkels/open-messaging-benchmark/issues/124)) ([50a013b](https://github.com/mihkels/open-messaging-benchmark/commit/50a013bb0d591b72e620a2cfb6b7067b6ecfc2be))
* expose schedule-corrected publish latency ([#125](https://github.com/mihkels/open-messaging-benchmark/issues/125)) ([d29b646](https://github.com/mihkels/open-messaging-benchmark/commit/d29b646e2c3b5e0c98c6caa8e960e09fd546badc))

## [0.1.3](https://github.com/mihkels/open-messaging-benchmark/compare/v0.1.2...v0.1.3) (2026-11-06)


### Bug Fixes

* handle oversized histogram payloads ([#98](https://github.com/mihkels/open-messaging-benchmark/issues/98)) ([081b630](https://github.com/mihkels/open-messaging-benchmark/commit/081b630d72f6d780b010955df58d74872736a7a5))
* preserve RocketMQ admin interrupt status ([#99](https://github.com/mihkels/open-messaging-benchmark/issues/99)) ([ad16302](https://github.com/mihkels/open-messaging-benchmark/commit/ad163028cbb91321c24fe56c27e096d9c0d06056))

## [0.1.2](https://github.com/mihkels/open-messaging-benchmark/compare/v0.1.1...v0.1.2) (2026-11-06)


### Bug Fixes

* Avoid SIGPIPE exits in omb-k8s.sh pipelines, ref: [#86](https://github.com/mihkels/open-messaging-benchmark/issues/86) ([#87](https://github.com/mihkels/open-messaging-benchmark/issues/87)) ([fe3a7e0](https://github.com/mihkels/open-messaging-benchmark/commit/fe3a7e055985f41d14889b5a86bc397ff38412d8))
* Upgrade OS packages in the runtime image, ref: [#65](https://github.com/mihkels/open-messaging-benchmark/issues/65) ([#66](https://github.com/mihkels/open-messaging-benchmark/issues/66)) ([279cd99](https://github.com/mihkels/open-messaging-benchmark/commit/279cd99f5a54803bc0e0971004b397868ef94a5f))


### Documentation

* Add CONTRIBUTING.md pointing to development docs, ref: [#49](https://github.com/mihkels/open-messaging-benchmark/issues/49) ([#67](https://github.com/mihkels/open-messaging-benchmark/issues/67)) ([a3c5a13](https://github.com/mihkels/open-messaging-benchmark/commit/a3c5a13bc426dde9b5257fa39cc5ddfe36991c6d))

## [0.1.1](https://github.com/mihkels/open-messaging-benchmark/compare/v0.1.0...v0.1.1) (2026-11-04)


### Dependencies

* Bump org.apache.rocketmq:rocketmq-tools from 5.1.0 to 5.5.1 ([#52](https://github.com/mihkels/open-messaging-benchmark/issues/52)) ([f9116ec](https://github.com/mihkels/open-messaging-benchmark/commit/f9116ec19f15b6ec61d20b3468acf0bb802f6074))

## [0.1.0](https://github.com/mihkels/open-messaging-benchmark/compare/v0.0.6...v0.1.0) (2026-11-04)


### Features

* Publish Docker images and Helm chart to Docker Hub, add local kind testing, ref: [#24](https://github.com/mihkels/open-messaging-benchmark/issues/24) ([c139d0d](https://github.com/mihkels/open-messaging-benchmark/commit/c139d0db26a156cf790392e9137b178517e0ddb2))
* Publish Docker images and Helm chart to Docker Hub, add local kind testing, ref: NOISSUE ([5c72a7d](https://github.com/mihkels/open-messaging-benchmark/commit/5c72a7d2b237f2a78df8e66b995da6c5d5f44db1))


### Bug Fixes

* Fix Redis ACL auth, Pravega client defaults and workload template defaults, ref: [#27](https://github.com/mihkels/open-messaging-benchmark/issues/27) ([61b5a09](https://github.com/mihkels/open-messaging-benchmark/commit/61b5a0926abf9b14ca0dfae2d15cf7347f95a2b2))
* Redis ACL auth order, Pravega client defaults, workload template defaults, ref: [#27](https://github.com/mihkels/open-messaging-benchmark/issues/27) ([213b1ed](https://github.com/mihkels/open-messaging-benchmark/commit/213b1ed7b981cd8759e5f7cf05469afa7ad9db63))


### Documentation

* Add Google Analytics to docs site, ref: [#30](https://github.com/mihkels/open-messaging-benchmark/issues/30) ([243bae6](https://github.com/mihkels/open-messaging-benchmark/commit/243bae6562573b14d3068687759ccc4d48aad988))
* Add Google Analytics with cookie consent, feedback and custom events, ref: [#30](https://github.com/mihkels/open-messaging-benchmark/issues/30) ([484e299](https://github.com/mihkels/open-messaging-benchmark/commit/484e2994278eda5269b941749b4cfb17946ca17b))
* Add landing page and review docs and README, ref: [#25](https://github.com/mihkels/open-messaging-benchmark/issues/25) ([cc42d5e](https://github.com/mihkels/open-messaging-benchmark/commit/cc42d5e33fed321b84c2f9e916f4d5fd1d2c4db5))
* Docs site landing page, docs review and slimmer README, ref: [#25](https://github.com/mihkels/open-messaging-benchmark/issues/25) ([fec81fa](https://github.com/mihkels/open-messaging-benchmark/commit/fec81fad0f43f3f0742db57ad448e5f7781cd8ca))
* Fix visual issues on docs pages and landing, ref: [#25](https://github.com/mihkels/open-messaging-benchmark/issues/25) ([8dba478](https://github.com/mihkels/open-messaging-benchmark/commit/8dba478e7de0c9c94820b9f17d86b6cb4c6e662e))
* Link site name to home, follow system theme, align landing cards, ref: [#25](https://github.com/mihkels/open-messaging-benchmark/issues/25) ([ae7611e](https://github.com/mihkels/open-messaging-benchmark/commit/ae7611ebf52134393478fc7d9b8c961c70e3a82f))
* Wrap landing terminal lines and even out landing grids, ref: [#25](https://github.com/mihkels/open-messaging-benchmark/issues/25) ([755b66d](https://github.com/mihkels/open-messaging-benchmark/commit/755b66dc45439eb984dda72d3b42f435c9811cf0))


### Dependencies

* bump com.hivemq:hivemq-mqtt-client from 1.3.8 to 1.4.1 ([bbdfd36](https://github.com/mihkels/open-messaging-benchmark/commit/bbdfd361a42e9dd493190fb47361e4c254e137c9))
* bump com.hivemq:hivemq-mqtt-client from 1.3.8 to 1.4.1, ref: NOISSUE ([0c2ac76](https://github.com/mihkels/open-messaging-benchmark/commit/0c2ac7681922bc29cad494475731416c28add7a7))
* bump org.apache.pulsar:pulsar-client-all from 4.2.5 to 5.0.1 ([8ec4a6a](https://github.com/mihkels/open-messaging-benchmark/commit/8ec4a6ad32732bcc75526219dd44d01ad7761779))
* bump org.apache.pulsar:pulsar-client-all from 4.2.5 to 5.0.1, ref: NOISSUE ([d57e24f](https://github.com/mihkels/open-messaging-benchmark/commit/d57e24f634b868fb43644395bfe3dded651e3294))
* bump org.apache.rocketmq:rocketmq-client-java from 5.0.7 to 5.2.2 ([f76d79f](https://github.com/mihkels/open-messaging-benchmark/commit/f76d79f445f09fd1d57d83dca0d34dee4f2db87c))
* bump org.apache.rocketmq:rocketmq-client-java from 5.0.7 to 5.2.2, ref: NOISSUE ([eba6205](https://github.com/mihkels/open-messaging-benchmark/commit/eba620584882961c43844164198ce85fa74d23fb))
