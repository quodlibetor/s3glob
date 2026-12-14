# Changelog

## [0.4.19](https://github.com/quodlibetor/s3glob/compare/v0.4.18...v0.4.19) - 2026-12-14

### ⚙️ Miscellaneous Tasks

- Make the coverage report independent of cargo's build layout by [@quodlibetor](https://github.com/quodlibetor) in [d32b596](https://github.com/quodlibetor/s3glob/commit/d32b5961d0ec52ee4c8f29845465fa78f5433b9d)

## [0.4.18](https://github.com/quodlibetor/s3glob/compare/v0.4.17...v0.4.18) - 2026-10-21

### 🚀 Features

- Retry throttled S3 requests and adapt parallelism by [@quodlibetor](https://github.com/quodlibetor) in [7bf5969](https://github.com/quodlibetor/s3glob/commit/7bf59695eaf97fcd7dfc2f0ba960e935eb7e4e1f)
- Verify TLS with the OS verifier by default by [@quodlibetor](https://github.com/quodlibetor) in [0ac66f3](https://github.com/quodlibetor/s3glob/commit/0ac66f312d50b8e46a88b2741a979c7d18d724f7)

### 🐛 Bug Fixes

- **(security)** Upgrade dependencies for RUSTSEC-2026-0382 by [@quodlibetor](https://github.com/quodlibetor) in [b522afc](https://github.com/quodlibetor/s3glob/commit/b522afcbe6d59c6693e49bc7ba2e14c927680dd8)
- Exit non-zero when S3 errors truncate results by [@quodlibetor](https://github.com/quodlibetor) in [f5869c5](https://github.com/quodlibetor/s3glob/commit/f5869c519f7029b757a40ba45318deb5ecd1954c)
- Keep going after prefix-discovery errors by default by [@quodlibetor](https://github.com/quodlibetor) in [a2bedac](https://github.com/quodlibetor/s3glob/commit/a2bedac565b7a6c2d2fd0a08de99f9c53fb1cbc7)

### 🧪 Testing

- Run integration tests against versitygw instead of MinIO by [@quodlibetor](https://github.com/quodlibetor) in [bc28ba2](https://github.com/quodlibetor/s3glob/commit/bc28ba2de5b3faabcaa9fce85d78e1ba2ade2aef)
- Stop running s3glob twice per integration test by [@quodlibetor](https://github.com/quodlibetor) in [c6ff264](https://github.com/quodlibetor/s3glob/commit/c6ff264da6c4e5e2d09b5922b3e6353d1d8d1e1b)
- Let unit tests pass under plain `cargo test` by [@quodlibetor](https://github.com/quodlibetor) in [9441d37](https://github.com/quodlibetor/s3glob/commit/9441d370cef2545a2d574b2e9c637e4550544749)

## [0.4.17](https://github.com/quodlibetor/s3glob/compare/v0.4.16...v0.4.17) - 2026-05-15

### 🚀 Features

- add JSON output to ls and dl by [@quodlibetor](https://github.com/quodlibetor) in [5bde7b9](https://github.com/quodlibetor/s3glob/commit/5bde7b9c34ceb789b6d790bd8a563bb58084ecf4)

## [0.4.16](https://github.com/quodlibetor/s3glob/compare/v0.4.15...v0.4.16) - 2026-05-14

### 🚀 Features

- replace ad-hoc progress with indicatif bars by [@quodlibetor](https://github.com/quodlibetor) in [eaa2788](https://github.com/quodlibetor/s3glob/commit/eaa27884bf6360ea8d51a8a7f4f0e907befab5de)

### 🐛 Bug Fixes

- **(security)** Upgrade astral-tokio-tar by [@quodlibetor](https://github.com/quodlibetor) in [153f095](https://github.com/quodlibetor/s3glob/commit/153f0957938fe6d53bc47b63b919389b8064f04f)
- exit cleanly on broken pipe and still emit the summary by [@quodlibetor](https://github.com/quodlibetor) in [1aa6e72](https://github.com/quodlibetor/s3glob/commit/1aa6e725e1cdef35767317dc8abf51b025ba914e)
- count objects and prefixes separately in ls summary by [@quodlibetor](https://github.com/quodlibetor) in [3e72761](https://github.com/quodlibetor/s3glob/commit/3e727616307137001e222339691dab81305a4ba9)

## [0.4.15](https://github.com/quodlibetor/s3glob/compare/v0.4.14...v0.4.15) - 2026-05-10

### 🚀 Features

- parallelize `**` listings via bounded BFS expansion by [@quodlibetor](https://github.com/quodlibetor) in [#104](https://github.com/quodlibetor/s3glob/pull/104)

### 🐛 Bug Fixes

- **(glob)** Fix two single-character may match delim bugs by [@quodlibetor](https://github.com/quodlibetor) in [47c82e4](https://github.com/quodlibetor/s3glob/commit/47c82e4a9f55488f4a573e12200c4b206ca8601b)
- **(matcher)** fix deadlock in prefix discovery by [@quodlibetor](https://github.com/quodlibetor) in [#102](https://github.com/quodlibetor/s3glob/pull/102)
- **(matcher)** canonical S3-correct prefix output by [@quodlibetor](https://github.com/quodlibetor) in [c2e4d7f](https://github.com/quodlibetor/s3glob/commit/c2e4d7fe0023e6f01990a5766d656f33de904218)

### 📚 Documentation

- README section on differences from globset and standard glob by [@quodlibetor](https://github.com/quodlibetor) in [2a23eb7](https://github.com/quodlibetor/s3glob/commit/2a23eb71ae9adaa6dfc8a413fee378d62f40fcf9)

### 🧪 Testing

- **(matcher)** Add proptests by [@quodlibetor](https://github.com/quodlibetor) in [#103](https://github.com/quodlibetor/s3glob/pull/103)

## [0.4.14](https://github.com/quodlibetor/s3glob/compare/v0.4.13...v0.4.14) - 2026-03-21

### 💼 Other

- Update aws-lc-rs for recent exploits by [@quodlibetor](https://github.com/quodlibetor) in [#94](https://github.com/quodlibetor/s3glob/pull/94)

## [0.4.13](https://github.com/quodlibetor/s3glob/compare/v0.4.12...v0.4.13) - 2026-03-16

### 🚀 Features

- Add --force-path-style flag for S3-compatible servers accessed by hostname by [@quodlibetor](https://github.com/quodlibetor) in [#93](https://github.com/quodlibetor/s3glob/pull/93)

## [0.4.12](https://github.com/quodlibetor/s3glob/compare/v0.4.11...v0.4.12) - 2026-03-14

### 🚀 Features

- **(tls)** Add experimental alternative platform-native TLS verification by [@quodlibetor](https://github.com/quodlibetor) in [#92](https://github.com/quodlibetor/s3glob/pull/92)

### 🐛 Bug Fixes

- Handle multiple log directives in S3GLOB_LOG env var by [@quodlibetor](https://github.com/quodlibetor) in [#91](https://github.com/quodlibetor/s3glob/pull/91)

## [0.4.11](https://github.com/quodlibetor/s3glob/compare/v0.4.10...v0.4.11) - 2026-03-08

### 🐛 Bug Fixes

- **(security)** Upgrade dependencies including aws-lc-rs by [@quodlibetor](https://github.com/quodlibetor) in [#89](https://github.com/quodlibetor/s3glob/pull/89)

## [0.4.10](https://github.com/quodlibetor/s3glob/compare/v0.4.9...v0.4.10) - 2026-02-21

### 🐛 Bug Fixes

- Re-enable AWS SSO after the recent upgrade by [@quodlibetor](https://github.com/quodlibetor) in [#80](https://github.com/quodlibetor/s3glob/pull/80)

### ⚙️ Miscellaneous Tasks

- upgrade cargo dist to back to axodotdev by [@quodlibetor](https://github.com/quodlibetor) in [#81](https://github.com/quodlibetor/s3glob/pull/81)

## [0.4.9](https://github.com/quodlibetor/s3glob/compare/v0.4.8...v0.4.9) - 2026-02-02

### 🚀 Features

- Handle --format for prefixes, add a new {kind} format by [@quodlibetor](https://github.com/quodlibetor) in [#68](https://github.com/quodlibetor/s3glob/pull/68)

### ⚙️ Miscellaneous Tasks

- Use BehaviorVersion::latest for aws client by [@quodlibetor](https://github.com/quodlibetor) in [#77](https://github.com/quodlibetor/s3glob/pull/77)

## [0.4.8](https://github.com/quodlibetor/s3glob/compare/v0.4.7...v0.4.8) - 2025-09-07

### 🐛 Bug Fixes

- Handle invalid RUST_LOG directives without panicking by [@quodlibetor](https://github.com/quodlibetor) in [#59](https://github.com/quodlibetor/s3glob/pull/59)

### ⚙️ Miscellaneous Tasks

- **(clippy)** Fix clippy::collapsible_if by [@quodlibetor](https://github.com/quodlibetor) in [#57](https://github.com/quodlibetor/s3glob/pull/57)

## [0.4.7](https://github.com/quodlibetor/s3glob/compare/v0.4.6...v0.4.7) - 2025-06-06

### 🐛 Bug Fixes

- Prefixes end with their delimiter by [@quodlibetor](https://github.com/quodlibetor) in [6ca0080](https://github.com/quodlibetor/s3glob/commit/6ca0080a695596ea68700a57f5937dfb32254d33)
- Include prefixes when an Any terminates a prefix by [@quodlibetor](https://github.com/quodlibetor) in [6df864b](https://github.com/quodlibetor/s3glob/commit/6df864b957c8e447079b4078c31cbdbc6db15ba4)
- handle objects and prefixes more consistently by [@quodlibetor](https://github.com/quodlibetor) in [f153df6](https://github.com/quodlibetor/s3glob/commit/f153df6bbcafc463c6a234047269b118c4ae8d7e)

### ⚙️ Miscellaneous Tasks

- Add cli color to tests run under mise by [@quodlibetor](https://github.com/quodlibetor) in [33eba8c](https://github.com/quodlibetor/s3glob/commit/33eba8cdfe5fd6a461645f52368b2b223fc0db35)

## [0.4.6](https://github.com/quodlibetor/s3glob/compare/v0.4.5...v0.4.6) - 2025-05-11

### 🐛 Bug Fixes

- Ensure that no non-matching prefixes are emitted by [@quodlibetor](https://github.com/quodlibetor) in [#40](https://github.com/quodlibetor/s3glob/pull/40)

## [0.4.5-prerelease.2](https://github.com/quodlibetor/s3glob/compare/v0.4.5-prerelease1...v0.4.5-prerelease.2) - 2025-05-04

### 📚 Documentation

- Mention the status of the project in the README by [@quodlibetor](https://github.com/quodlibetor) in [659d7c3](https://github.com/quodlibetor/s3glob/commit/659d7c3714e1180f48c7b751c2c48a45cd9911db)

## [0.4.5-prerelease1](https://github.com/quodlibetor/s3glob/compare/v0.4.4...v0.4.5-prerelease1) - 2025-05-04

### 🐛 Bug Fixes

- **(release)** Attempt to fix the brew publish command by [@quodlibetor](https://github.com/quodlibetor) in [#39](https://github.com/quodlibetor/s3glob/pull/39)

## [0.4.4](https://github.com/quodlibetor/s3glob/compare/v0.4.3...v0.4.4) - 2025-05-03

### 📚 Documentation

- Fix dl description in README by [@quodlibetor](https://github.com/quodlibetor) in [8cc2052](https://github.com/quodlibetor/s3glob/commit/8cc2052870dd9e602490de3d225b87e298ec01ac)
- Fix README description of glob rules by [@quodlibetor](https://github.com/quodlibetor) in [7b76d0c](https://github.com/quodlibetor/s3glob/commit/7b76d0cb69afcb203c0181187c65ddbd077b47d1)

### ⚡ Performance

- Don't double check or scan literal objects by [@quodlibetor](https://github.com/quodlibetor) in [#38](https://github.com/quodlibetor/s3glob/pull/38)

### ⚙️ Miscellaneous Tasks

- Remove unnecessary struct pattern in match by [@quodlibetor](https://github.com/quodlibetor) in [ffb3fed](https://github.com/quodlibetor/s3glob/commit/ffb3fed9c5821343ee911f80238b553ecc1416d4)
- Update release github runners to 22.04 by [@quodlibetor](https://github.com/quodlibetor) in [#35](https://github.com/quodlibetor/s3glob/pull/35)

## [0.4.3](https://github.com/quodlibetor/s3glob/compare/v0.4.2...v0.4.3) - 2025-03-01

### 🐛 Bug Fixes

- LCP message needs a newline prepended by [@quodlibetor](https://github.com/quodlibetor) in [79bbe08](https://github.com/quodlibetor/s3glob/commit/79bbe08382f812d786dbee85c2307a76f9e72149)
- Remove workaround for minio in tests by [@quodlibetor](https://github.com/quodlibetor) in [6e7777f](https://github.com/quodlibetor/s3glob/commit/6e7777f9749c43bfb8a60a88a32d8e7116f42cf2)
- Get rid of Docker login in CI to get dependabot working by [@quodlibetor](https://github.com/quodlibetor) in [#23](https://github.com/quodlibetor/s3glob/pull/23)

### 📚 Documentation

- Improve error message for no matches found by [@quodlibetor](https://github.com/quodlibetor) in [36a4ef8](https://github.com/quodlibetor/s3glob/commit/36a4ef8dcc0e7fe0a4f3ef5638fe68bf842de916)

### ⚙️ Miscellaneous Tasks

- Remove dead code from early experimentation by [@quodlibetor](https://github.com/quodlibetor) in [e21bb7d](https://github.com/quodlibetor/s3glob/commit/e21bb7d413fc14aaf7e02ea69de47ca29770d0e1)
- Update to edition 2024 by [@quodlibetor](https://github.com/quodlibetor) in [465f9f5](https://github.com/quodlibetor/s3glob/commit/465f9f53b696070ac7ba6d56902e19ff8dbba697)

## [0.4.2](https://github.com/quodlibetor/s3glob/compare/v0.4.1...v0.4.2) - 2025-02-28

### 🚀 Features

- Add a --quiet/-q flag to suppress progress messages by [@quodlibetor](https://github.com/quodlibetor) in [1730ef8](https://github.com/quodlibetor/s3glob/commit/1730ef8603695e10e50297982bb129243dc1c495)
- Add a --max-parallelism flag, defaulting to 10,000 by [@quodlibetor](https://github.com/quodlibetor) in [eb86ae4](https://github.com/quodlibetor/s3glob/commit/eb86ae49d71a293a3e9ddff2a92b5633ffc13d4a)

### 📚 Documentation

- Add a gif of s3glob in action to the README by [@quodlibetor](https://github.com/quodlibetor) in [27f8dbe](https://github.com/quodlibetor/s3glob/commit/27f8dbe0d203ec6185ae0dec73d31a17efbbc226)

### ⚙️ Miscellaneous Tasks

- Keep track of the max prefixes seen for better messaging by [@quodlibetor](https://github.com/quodlibetor) in [a7ebb41](https://github.com/quodlibetor/s3glob/commit/a7ebb4158fc3d9f34500dd534cbe7990df6df4b5)

## [0.4.1](https://github.com/quodlibetor/s3glob/compare/v0.4.0...v0.4.1) - 2025-02-26

### 🚀 Features

- **breaking** Prefix prefix display with PRE prefix by [@quodlibetor](https://github.com/quodlibetor) in [f99adf1](https://github.com/quodlibetor/s3glob/commit/f99adf1e2b37fa2a44e33b48de2b21dff668818e)
- Add a "shortest" algorithm for --path-mode by [@quodlibetor](https://github.com/quodlibetor) in [14c1376](https://github.com/quodlibetor/s3glob/commit/14c13762679acba0600be39b74ece515a620aaa0)
- Add a --flatten download arg that replaces / with - by [@quodlibetor](https://github.com/quodlibetor) in [bc9ae52](https://github.com/quodlibetor/s3glob/commit/bc9ae52451f8196df5832ec20958ce2f031bedf6)

### ⚙️ Miscellaneous Tasks

- Fix link in CHANGELOG.md by [@quodlibetor](https://github.com/quodlibetor) in [6813927](https://github.com/quodlibetor/s3glob/commit/6813927f5cdee1a42b44481a060c682fbbacd9e4)
- Split unit and integration test jobs by [@quodlibetor](https://github.com/quodlibetor) in [de6e56f](https://github.com/quodlibetor/s3glob/commit/de6e56feddad0be98d35c40ae7585feab2ffbae5)
- Fix changelog template by [@quodlibetor](https://github.com/quodlibetor) in [09e3e80](https://github.com/quodlibetor/s3glob/commit/09e3e8069b22d4f8ac4b76d139a7109943220bd3)

## [0.4.0](https://github.com/quodlibetor/s3glob/compare/v0.3.1...v0.4.0) - 2025-02-26

### 🚀 Features

- **breaking** Support listing intermediate prefixes, not just full objects by [@quodlibetor](https://github.com/quodlibetor) in [8ba6dc6](https://github.com/quodlibetor/s3glob/commit/8ba6dc621f5859e65aba3f4e2eae2d6f241c7b87)

### 🐛 Bug Fixes

- Return a useful error if a glob filters out all prefixes by [@quodlibetor](https://github.com/quodlibetor) in [5708291](https://github.com/quodlibetor/s3glob/commit/570829165ebf3992881e15b757e037d7e532305d)
- Correctly end when there are no more files to download by [@quodlibetor](https://github.com/quodlibetor) in [a25564b](https://github.com/quodlibetor/s3glob/commit/a25564bc7acbccddad56c0904359e237f30ac317)

### 📚 Documentation

- Add comment explaining downloader pools by [@quodlibetor](https://github.com/quodlibetor) in [25b1411](https://github.com/quodlibetor/s3glob/commit/25b14110ae2ebfe1fa077476527b2014adce3018)

### ⚙️ Miscellaneous Tasks

- Improve changelog generation with github links by [@quodlibetor](https://github.com/quodlibetor) in [9f7f93b](https://github.com/quodlibetor/s3glob/commit/9f7f93bca87d3d74a0f127f1602a6ab4151e688e)

## [0.3.1](https://github.com/quodlibetor/s3glob/compare/v0.3.0...v0.3.1) - 2025-02-22

### ⚡ Performance

- Download objects in parallel for (potentially) huge speedups by [@quodlibetor](https://github.com/quodlibetor) in [#13](https://github.com/quodlibetor/s3glob/pull/13)

## [0.3.0](https://github.com/quodlibetor/s3glob/compare/v0.2.7...v0.3.0) - 2025-02-20

### 🚀 Features

- Add --path-mode and change default download behavior to only keep paths after glob patterns by [@quodlibetor](https://github.com/quodlibetor) in [958fc6e](https://github.com/quodlibetor/s3glob/commit/958fc6e26e44755b42d83b07316525250561e1c5)

## [0.2.7](https://github.com/quodlibetor/s3glob/compare/v0.2.6...v0.2.7) - 2025-02-19

### 🚀 Features

- Better error when all generated prefixes become invalid by [@quodlibetor](https://github.com/quodlibetor) in [8c54af1](https://github.com/quodlibetor/s3glob/commit/8c54af1c945ecf47c332a1d74d5f2eddfe554349)

### 🐛 Bug Fixes

- Small improvements to progress output by [@quodlibetor](https://github.com/quodlibetor) in [d071674](https://github.com/quodlibetor/s3glob/commit/d07167461c3452aa737594b06bc11f3e130cf7fe)
- -vvv should generate a directive that parses by [@quodlibetor](https://github.com/quodlibetor) in [f6876c6](https://github.com/quodlibetor/s3glob/commit/f6876c6f2635c5d14a1df79e339612dd9ebe54f1)

### ⚡ Performance

- Use a set for some "prefix contains" queries by [@quodlibetor](https://github.com/quodlibetor) in [bf50c5c](https://github.com/quodlibetor/s3glob/commit/bf50c5c27356f41b3cc399f176876d221a89c9a9)

### ⚙️ Miscellaneous Tasks

- Reduce toomanyrequests Docker Hub errors in CI by [@quodlibetor](https://github.com/quodlibetor) in [#9](https://github.com/quodlibetor/s3glob/pull/9)
- Add github attestations to dist release config by [@quodlibetor](https://github.com/quodlibetor) in [#11](https://github.com/quodlibetor/s3glob/pull/11)

## [0.2.6](https://github.com/quodlibetor/s3glob/compare/v0.2.5...v0.2.6) - 2025-02-17

### 🐛 Bug Fixes

- Support character ranges [a-c] in prefix generation by [@quodlibetor](https://github.com/quodlibetor) in [f3b1393](https://github.com/quodlibetor/s3glob/commit/f3b139351ce22c3065b4ba804a881147bf7a0bc6)

## [0.2.5](https://github.com/quodlibetor/s3glob/compare/v0.2.4...v0.2.5) - 2025-02-15

### 🚀 Features

- Add the ability to stream output by [@quodlibetor](https://github.com/quodlibetor) in [bcfc81a](https://github.com/quodlibetor/s3glob/commit/bcfc81a3ea2e29c528a23cb2dde3f25170b19612)
- Warn when a large number of prefixes are being discovered by [@quodlibetor](https://github.com/quodlibetor) in [a5c5d1c](https://github.com/quodlibetor/s3glob/commit/a5c5d1c86fcab44eb9754e81f0ae1ea8c93459f8)

### 🐛 Bug Fixes

- Support actual aws cli option --no-sign-request by [@quodlibetor](https://github.com/quodlibetor) in [04b718a](https://github.com/quodlibetor/s3glob/commit/04b718a54f0170ad7f660d5d70f80e066e10460d)

## [0.2.4](https://github.com/quodlibetor/s3glob/compare/v0.2.3...v0.2.4) - 2025-02-14

### 🐛 Bug Fixes

- Don't try to find prefixes in file parts by [@quodlibetor](https://github.com/quodlibetor) in [359331b](https://github.com/quodlibetor/s3glob/commit/359331bf3878eac953d9578e36052f8e0e1e3898)

### 📚 Documentation

- Point out the parallelism help when few prefixes are found by [@quodlibetor](https://github.com/quodlibetor) in [f07d3b1](https://github.com/quodlibetor/s3glob/commit/f07d3b129df0b8c20fab9428163b399830ea8ff1)

## [0.2.3](https://github.com/quodlibetor/s3glob/compare/v0.2.2...v0.2.3) - 2025-02-13

### 🐛 Bug Fixes

- Skip prefix discovery in the file part of keys by [@quodlibetor](https://github.com/quodlibetor) in [9d7726a](https://github.com/quodlibetor/s3glob/commit/9d7726a3446f922fee072918d28528ce05249f8b)
- Show full errors for bucket discovery by [@quodlibetor](https://github.com/quodlibetor) in [038451d](https://github.com/quodlibetor/s3glob/commit/038451d71613530f0da63b8aa78c7f92f9540fdb)

### 📚 Documentation

- Add an s3glob help parallelism command by [@quodlibetor](https://github.com/quodlibetor) in [d0c5a65](https://github.com/quodlibetor/s3glob/commit/d0c5a6590eb419a3961e6fa1502c3c59ebb8e0ac)

## [0.2.2](https://github.com/quodlibetor/s3glob/compare/v0.2.1...v0.2.2) - 2025-02-13

### 🐛 Bug Fixes

- Improve error messages by [@quodlibetor](https://github.com/quodlibetor) in [ec42518](https://github.com/quodlibetor/s3glob/commit/ec42518ce077eac246739c00f3c4c653ac753236)
- Handle globs at the end of keys better by [@quodlibetor](https://github.com/quodlibetor) in [50fcd20](https://github.com/quodlibetor/s3glob/commit/50fcd209b23af3e800e3d6b14d46c4a57f020f6b)

### ⚡ Performance

- Ensure reasonable concurrency as base for scan by [@quodlibetor](https://github.com/quodlibetor) in [3fce5b2](https://github.com/quodlibetor/s3glob/commit/3fce5b2be0d944b3196c1cf8fc169aeb611efea7)
- Parallelize "directory" scanning for prefixes by [@quodlibetor](https://github.com/quodlibetor) in [ab4aba0](https://github.com/quodlibetor/s3glob/commit/ab4aba0931f13b18ce2477761dc2f967232e1ae1)

### ⚙️ Miscellaneous Tasks

- Add cargo nextest test timeouts by [@quodlibetor](https://github.com/quodlibetor) in [626c6c3](https://github.com/quodlibetor/s3glob/commit/626c6c339eefbc2e28a8cf9f04954639e56034ee)

## [0.2.1](https://github.com/quodlibetor/s3glob/compare/v0.2.0...v0.2.1) - 2025-02-12

### 🚀 Features

- Do region auto-discovery for buckets by [@quodlibetor](https://github.com/quodlibetor) in [ed7cc9d](https://github.com/quodlibetor/s3glob/commit/ed7cc9d2a3bd41cf0264a964f3bb6ff027346394)
- Improve documentation in the README and cli by [@quodlibetor](https://github.com/quodlibetor) in [49469a9](https://github.com/quodlibetor/s3glob/commit/49469a96cc57bca706706453c2a4bf8720805eae)
- Provide a --no-sign-requests flag for public buckets by [@quodlibetor](https://github.com/quodlibetor) in [9c69788](https://github.com/quodlibetor/s3glob/commit/9c697886baa784ef107c59a2f3e4285ce058ee03)

### ⚙️ Miscellaneous Tasks

- Add mise config for dev tools by [@quodlibetor](https://github.com/quodlibetor) in [09115f0](https://github.com/quodlibetor/s3glob/commit/09115f08c0dad7699c5eef5e131218e7b3fb9b92)

## [0.2.0](https://github.com/quodlibetor/s3glob/compare/v0.1.1...v0.2.0) - 2025-02-11

### 🚀 Features

- Add support for downloading matches by [@quodlibetor](https://github.com/quodlibetor) in [712df04](https://github.com/quodlibetor/s3glob/commit/712df04fc2523e2c86f6ed9dfa63ff2e5d0ee4ee)
- Add {uri} as a list format token by [@quodlibetor](https://github.com/quodlibetor) in [ba1b599](https://github.com/quodlibetor/s3glob/commit/ba1b599573c5b02874d96f825e0398c2d0a49f39)
- Dramatically improve performance for early patterns by [@quodlibetor](https://github.com/quodlibetor) in [01e17a1](https://github.com/quodlibetor/s3glob/commit/01e17a11822f803774b1eaa59dbc4ca22d66256b)

### ⚙️ Miscellaneous Tasks

- Recognize more release comments in cliff by [@quodlibetor](https://github.com/quodlibetor) in [179e750](https://github.com/quodlibetor/s3glob/commit/179e7501c38c113b3baf7d024440cda3069c5fd9)
- Use cargo-nextest in CI by [@quodlibetor](https://github.com/quodlibetor) in [13c56b9](https://github.com/quodlibetor/s3glob/commit/13c56b9b89d3ab2677bc9ff13e57e716471c2780)

## [0.1.1](https://github.com/quodlibetor/s3glob/compare/v0.1.0...v0.1.1) - 2025-01-20

### 🚀 Features

- Add the ability for users to specify the output format by [@quodlibetor](https://github.com/quodlibetor) in [7efdcef](https://github.com/quodlibetor/s3glob/commit/7efdcef774c5f61dcd27605190ec46869ae180ce)

### 🐛 Bug Fixes

- Ensure that globs in the file part still get searched by [@quodlibetor](https://github.com/quodlibetor) in [25179a4](https://github.com/quodlibetor/s3glob/commit/25179a47e84772bf272187b75c4a6a00ca1e42d7)

<!-- generated by git-cliff -->
