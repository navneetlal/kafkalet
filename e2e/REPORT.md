# kafkalet — end-to-end test report

Branch `e2e-testing`, tested 2026-12-07 on macOS (Darwin 27.2, arm64), Docker Desktop,
Go 1.27.4 (system) / 1.25.5 (Wails builds), Node 22, Wails v2.13.0, Apache Kafka 3.9.1 (KRaft),
Confluent Schema Registry 7.7.1. Everything ran against local Docker clusters created in
`e2e/docker-compose.yml`, bound to 127.0.0.1. No remote or production broker was contacted.
The only outbound call was the app's own update check to `api.github.com` at startup.

## Verdict: **Yes, with caveats**

- **Safe for daily use as a read-mostly viewer.** That covers browsing topics, observing and
  decoding messages (including Avro), seeking by time, and checking consumer-group lag.
- **Observer mode is safe.** The most important property holds: observer mode never created
  a consumer group and never wrote to `__consumer_offsets`, in the backend suite and through
  the UI. Consumer mode commits only when the user clicks Commit.
- **Connects reliably.** Plain, SCRAM, TLS (CA, JKS and PKCS12 truststores) and mTLS all
  connect, give clear errors and never hang.
- **Survives failures.** A broker killed mid-stream lost no messages.
- **Fast enough.** Performance is fine for normal clusters.

**Fixed on this branch since the first report** (separate commits, see
[App source changes](#app-source-changes)). Each fix is verified by its e2e test against the
broker:

1. **Changing topic configs.** Broker rejections are now reported (B2).
2. **Editing a broker's connection.** Admin calls now go to the new cluster (B3).
3. **Truststore passwords.** They stay in the keychain only. Plaintext passwords from older
   versions are migrated out of `profiles.json` on start (B4).
4. **Health checks.** Offline partitions are counted and shown (B5).
5. **Producing to compacted/Debezium topics.** Empty key = null key, and a tombstone checkbox
   produces a null value (B12).
6. **Search.** It finishes and says Done, MaxResults is exact, and Avro content is searchable
   (B8–B10). Results now show even when no stream tab is open (B25, found by the new UI test).
7. **Stream failures are visible.** A dead broker, a missing group ACL or a broker outage shows
   a red banner, a toast and a dot on the session tab, naming the broker or error (B11).
8. **Binary data and nulls.** Keys and values keep their original bytes, with an encoding
   flag (`null`/`utf8`/`base64`/`avro`). A Schema Registry decode failure no longer destroys
   the value; it is flagged instead. Tombstones and null keys are distinguishable from empty
   ones (B13, B18).
9. **Topic list after create/delete** is up to date without a refresh (B14).
10. **10,000-message view cap** is shown: "showing latest 10,000 of N received" (B15).
11. **Deleting a profile or broker** removes all its keychain secrets (B7).
12. **Background stream tabs** keep receiving, also while Settings is open (B26).
13. **Error messages** lead with the cause: `authentication failed`, `TLS problem`,
    `broker unreachable`; a produce that reached no broker says so; resetting an active group
    says to stop its consumers (B20).
14. **Truststores** load without temp files and without the password on a command line (B23).
15. **Cluster info** names the active KRaft controller (B19); **topic configs** show where each
    value comes from (B21); the **topic list** is virtualized (B22).

**Still open; don't rely on these yet:**

- **Keychain-less fallback.** `secrets.enc` can be decrypted with world-readable machine data
  (B6).
- **CSV export.** No formula escaping, decoded key missing (B16, B17).
- **Consumer-mode Commit** commits everything the backend fetched, which can be more than the
  10,000 messages the UI keeps (see Backend review).

## How the app is structured

- `main.go` starts a Wails v2 app and binds one `App` struct (`app.go`, about 70 thin RPC
  methods). The frontend calls these over Wails IPC; the backend pushes events back.
- `internal/profile`: `profiles.json` store (profiles → brokers → named credentials). Secrets
  go to the OS keychain (go-keyring), with a silent fallback to an AES file `secrets.enc`.
- `internal/broker`: franz-go client factory (SASL/TLS), a client pool (2-min idle TTL), a
  `MetaCache` (topics 30s, cluster info 60s, stats 15s), kadm admin operations, a one-shot
  producer and a rate watcher.
- `internal/stream`:
  - observer = direct partition consumption with no group;
  - consumer = group with auto-commit disabled, committing only on explicit Commit.
  - Every record is emitted as a Wails event `stream:<id>`.
- `internal/search`: bounded topic scan (`search:match`/`search:progress` events).
- `internal/schema`: Confluent SR client with an LRU cache and goavro decoding.
- `internal/tlsutil`: converts JKS/PKCS12 to PEM via `keytool`/`openssl`.
- Frontend: React + zustand, feature-sliced. The message list is virtualized with a
  10,000-message buffer and RAF batching. It subscribed only to the active session (B26;
  every session now). CSV/JSON
  export is done in TypeScript and saved through a native dialog (`SaveTextFile`).

## Reproduce

```bash
e2e/scripts/up.sh && e2e/scripts/seed.sh                 # 6 containers healthy in ~19 s, seed ~4 s
e2e/scripts/run-backend-tests.sh                          # backend suite (sandbox HOME, real keychain, cleaned after)
KEYCHAIN=none e2e/scripts/run-backend-tests.sh -run 'TestE2E_Credentials|TestE2E_SecretFileStore'
node e2e/ui/export-check.mjs && python3 -I e2e/ui/verify-export.py
e2e/scripts/ui-dev.sh &   (cd e2e/ui && npm i && npx playwright test app.spec.ts)   # UI
go run ./e2e/perf/manytopics -n 520 && KAFKALET_E2E_PERF=1 e2e/scripts/run-backend-tests.sh -run TestE2E_Perf
(cd e2e/ui && KAFKALET_UI_PERF=1 npx playwright test perf.spec.ts); python3 -I e2e/perf/coldstart.py 5
go run ./e2e/perf/manytopics -delete; e2e/scripts/ui-cleanup.sh; e2e/scripts/down.sh
```

### Layout

| Path | Contents |
|---|---|
| `docker-compose.yml`, `config/` | `plain` (3 KRaft brokers + SR), `scram` (SASL_PLAINTEXT SCRAM-SHA-512 + ACLs), `tls` (SSL :39092, mTLS :39093) |
| `certs/gen-certs.sh` | CA, rogue CA, broker/client/rogue-client certs, PKCS12 + JKS truststores (`certs/out/`, git-ignored) |
| `fixtures/`, `seed/` | Deterministic topics/messages (JSON, string, binary/non-UTF-8, Avro + bad schema id, 60k load, compacted, sparse, hourly timestamps), group `e2e.lagging` with lag 100, SCRAM ACLs |
| `backend/*_test.go` | Integration tests, build tag `e2e`, overlaid into package `main` with `go test -overlay`. They call the real bound `App` methods; ground truth comes from `kafka-*.sh` in the containers and an independent franz-go reader. |
| `ui/` | Playwright 1.48.2 against the `wails dev` URL (`app.spec.ts`, `perf.spec.ts`, `helpers.ts`); export check (`export-check.mjs` runs the app's own `exportMessages.ts`, verified with Python's `csv`) |
| `perf/` | Cold start/idle memory of the built `.app` (`coldstart.py`, `winprobe.swift`), `manytopics` |
| `results/` | All logs and JSON results. `screenshots/`: UI screenshots |

## Test results

Totals (counts include subtests):

- **Backend, first run** (before fixes): 57 pass, 21 fail, 1 skipped (`results/backend-tests.log`).
- **Backend, after the B2/B3/B4/B5/B12 fixes:** 62 pass, 17 fail, 3 skipped
  (`results/backend-tests-after-fixes.log`). The skips are the perf tests and the
  `KEYCHAIN=none` test. No test regressed; every remaining failure is an open bug.
- **Backend, after the second batch (B7, B8–B11, B13–B15, B18):** 81 pass, 1 fail, 3 skipped
  (`results/backend-tests-after-batch2.log`). The failure is B19 (still open). Tests whose
  assertions encoded the old behaviour were tightened (exact byte round-trip via the encoding
  flags, a single non-flapping error status, all four secret kinds on DeleteBroker); new:
  `Topics_ListFreshAfterCreateDelete`, search on an empty time range and with a caller-chosen
  session ID.
- **Backend, after the third batch (B19–B23, B26):** 83 pass, 0 fail, 3 skipped
  (`results/backend-tests-after-batch3.log`). Tightened: each connect failure must name its
  category, produce to a dead broker must say no broker was reachable, the active-group reset
  must say to stop its consumers, topic config sources are asserted. New:
  `TLS_TruststoreNoLeaks`.
- **Export:** pass (re-run after the third batch; same two findings, B16/B17).
- **No-keychain run:** 2 fail, both expected bugs (not re-run).
- **UI** (after the third batch, incl. the new background-tab test): 14 pass, 1 skipped
  (`results/ui-tests.json`). The spec now finds topics through the search box and checks the
  topic list by scrolling it, since rows outside the viewport are not mounted (B22); it also
  passes with the 520 perf topics on the cluster.
- **Perf:** UI perf spec 3 pass (incl. the B11 banner, B15 notice and B22 assertions;
  `results/perf-ui.json`). Backend perf not re-run.

Every failure is an app bug listed below. None is a test flake. Rows marked **FIXED** failed
in the first run and pass after the fix.

| Feature | Result | Notes |
|---|---|---|
| **Build & static** | | |
| `wails build` with Go 1.27.4 | BLOCKED (env) | Wails CLI v2.13 package loader: `internal error: package "fmt" without types`. Workaround: `GOTOOLCHAIN=go1.25.5` |
| `wails build` at HEAD (macOS/Linux) | FAIL → fixed | B1. The app does not compile; fixed in a separate commit `c3d5222` |
| Build size / time | PASS | `kafkalet.app` 15 MB (binary 14.9 MB; README says ~15 MB). 210 s cold (incl. npm install), 7–14 s warm. No Go warnings; npm deprecation warnings only |
| `go test ./...` | PASS (vacuous) | The repo has **no tests**. 0% coverage |
| `npm run lint` | FAIL | No ESLint config in the repo (`results/frontend-lint.log`) |
| `tsc --noEmit` | PASS | |
| `gofmt -l` | 11 files | Cosmetic |
| **Connect** | | |
| Plain (3 seeds, single seed) | PASS | |
| SCRAM-SHA-512 right credentials | PASS | |
| SCRAM wrong password / unknown user / SCRAM-256 / no auth against SASL port | **FIXED** (B20) | Clear errors in about 330 ms. Was prefixed `broker unreachable:`; now `authentication failed: SASL_AUTHENTICATION_FAILED: …` (asserted per case) |
| TLS: CA file, PKCS12 truststore, JKS truststore, insecure-skip | PASS | |
| TLS: wrong CA, system roots, missing CA file, wrong truststore password, TLS against plaintext port | PASS | Clear errors, bounded time. Certificate and handshake failures now start with `TLS problem:` (B20) |
| Truststore load leaves no temp files, password never on a command line | **FIXED** (B23) | `TLS_TruststoreNoLeaks`: 7 JKS/PKCS12 loads (one with a wrong password), `ps` sampled every 10 ms: 0 temp dirs, password never in any argv |
| mTLS: ok / no client cert / cert from rogue CA | PASS | |
| Unreachable: refused / DNS / blackhole | PASS | Blackhole bounded at 10 s; nothing hangs. Prefix `broker unreachable:` |
| Unreachable: ListTopics, GetClusterInfo/Stats, ListAllConsumerGroups, Produce | PASS | ≤15 s each. Produce now says `no broker reachable within 10s: broker unreachable: still connecting to 10.255.255.1:9092` (was `no acknowledgement … context deadline exceeded`, B20) |
| Unreachable: StartObserver | **FIXED** (B11) | Was: a session, then silence forever. Now a `stream-status` error after 10 s: `cannot connect to 10.255.255.1:9092: … i/o timeout` |
| Saved profiles reconnect (fresh App, same config) | PASS | |
| **Cluster** | | |
| Cluster info and stats vs CLI | **FIXED** (B19) | Topics and partitions match. Was: "Controller" a random broker. Now the KRaft quorum leader (`DescribeQuorum`), = `kafka-metadata-quorum.sh` LeaderId |
| One broker stopped: stats vs CLI | **FIXED** (B5) | Was: offline 0 vs CLI 2, total 30 vs 32. Now offline 2, URP 26, total 32 (all = CLI). Topic detail shows the offline partitions with leader -1 |
| One broker stopped: observer on 60k topic | PASS | 60,000/60,000 unique, 0 duplicates |
| Broker SIGKILLed mid-stream (backend) | PASS | 9,138/9,138 acked messages observed; longest stall 7.4 s. After the B11 fix: exactly one error status naming `localhost:19093`, no flapping |
| Broker count after a stop | PASS | Drops to 2 once the controller fences the broker (8.6 s; `broker.session.timeout.ms` = 9 s). Not an app bug |
| **Topics** | | |
| List vs `kafka-topics.sh` (incl. 60k message count) | PASS | |
| Create 5p/RF2 → CLI | PASS | |
| Alter configs (valid) → `kafka-configs.sh` | PASS | |
| Alter configs (invalid value / unknown key) | **FIXED** (B2) | Was: success, nothing changed. Now e.g. `INVALID_CONFIG: … Unknown topic config name: no.such.config` |
| Create errors (duplicate, RF > brokers, bad name), delete missing | PASS | Clear messages |
| Delete → CLI | PASS | |
| `ListTopics` right after create/delete, 5 rounds | **FIXED** (B14) | 0 stale listings. Create/Delete now wait (≤5 s) until the listing reflects the change and cache that listing |
| Topic created outside the app shows after refresh | PASS | Within the KRaft propagation delay |
| Edit broker address → subsequent calls | **FIXED** (B3) | Was: still talked to the old cluster. Now the new one |
| Topic config `ReadOnly`/`IsDefault`/source | **FIXED** (B21) | The 4 altered keys are non-default with source `topic`; inherited `segment.bytes` is default. 36 entries: 32 `default`, 4 `topic`; Kafka reports none read-only or sensitive for topics. The dialog badges overrides and read-only keys and masks sensitive ones |
| **Produce** | | |
| Exact key/value/headers/partition bytes (UTF-8, emoji, JSON) | PASS | Verified with an independent reader |
| Empty key → null key | **FIXED** (B12) | Was: zero-length key, 24/24 in partition 3. Now null; spread over all 6 partitions |
| Tombstone (null value) | **FIXED** (B12) | `NullValue` / "Tombstone" checkbox produces a null value (backend + UI, verified with the console consumer). An empty value without it stays a 0-byte value |
| Errors: missing topic, partition out of range | PASS | `UNKNOWN_TOPIC_OR_PARTITION` in about 1 s |
| **Observer / consumer** | | |
| **Observer creates no group and commits nothing** | **PASS** | Group list unchanged, `__consumer_offsets` end offset unchanged (backend + UI) |
| Observer works without any group ACL (SCRAM reader) | PASS | |
| Consumer mode without group ACL | **FIXED** (B11) | Was: silent. Now an error status `GROUP_AUTHORIZATION_FAILED: Not authorized to access group` |
| Consumer commits only on Commit | PASS | Nothing committed after 6 s. Commit = log-end offsets; restart doesn't redeliver; leaves the group promptly |
| Consumer stopped without Commit | PASS | No offsets written |
| Seek to timestamp: middle, between messages, before first, after last, multi-partition | PASS | |
| Regex / substring filter (UI) | PASS | 67/200 "purchase" |
| **Decoding** | | |
| Binary / non-UTF-8 without SR | PASS | Base64 with `valueEncoding: base64`; every key/value round-trips byte-exact |
| Binary with SR configured | **FIXED** (B13) | Was: 10/50 values starting with `0x00` replaced by an error string. Now all 50 round-trip; those 10 carry `decodeError` (warning icon in the UI) |
| Avro via SR (100 records + unknown schema id) | PASS | Union rendered as `{"string":…}`, timestamp-millis as a number. `key` is now the raw bytes and `decodedKey` the Avro JSON (was: decoded JSON in `key` with SR, raw without). Bad id: raw bytes + `decodeError: … Schema 999999 not found` |
| Tombstone vs empty value, null vs empty key | **FIXED** (B18) | `valueEncoding`/`keyEncoding` = `null` vs `utf8`. UI shows "null (tombstone)" vs "empty" (screenshot 09c) |
| **Search** | | |
| Regex key, substring value, key+value, 60k regex, sparse partitions | **FIXED** (B8) | Was: Done never reported. Now Done in ~110 ms (60k regex: 60,000 scanned, 10 matches) |
| Timestamp window; empty time range | PASS | Empty range finishes at once with 0 matches |
| MaxResults = 5 | **FIXED** (B9) | Was: 19,952. Now exactly 5 (5 scanned) |
| Avro value content | **FIXED** (B10) | Was: 0/100. Now 100/100, matched on the decoded JSON |
| Caller-chosen session ID (`SearchRequest.sessionId`) | PASS (new) | Used by the UI so it subscribes before the scan starts |
| Invalid regex | PASS | Clear error |
| **Export** | | |
| JSON (5 datasets incl. Avro, binary, CSV-hostile text) | PASS | Round-trips exactly |
| CSV (RFC 4180 parse with Python `csv`) | PASS | Rows and columns exact; quotes, commas, newlines, unicode fine |
| `SaveTextFile` byte-exact; cancelled dialog is a no-op | PASS | |
| CSV formula injection | FINDING | B16. `=HYPERLINK(…)` written unescaped |
| Decoded key in CSV | FINDING | B17 |
| **Consumer groups** | | |
| Lag vs `kafka-consumer-groups.sh` (total 100, per partition), state | PASS | Backend + UI |
| Members (clientId, host, topics) | PASS | |
| Reset inactive group: earliest / latest / timestamp / after-last | PASS | Other topics untouched; invalid value gives a clear error |
| Reset active group | **FIXED** (B20) | Refused before any commit: `group "…" has 1 active member(s) (state Stable): stop its consumers before resetting offsets`. Was: the broker's `UNKNOWN_MEMBER_ID…` |
| Delete inactive / active group | PASS | Active gives `NON_EMPTY_GROUP` |
| Non-existent group detail | NOTE | Returns `State: Dead`, no error |
| **Credentials** | | |
| SASL + SR passwords in the keychain only | PASS | Checked with `security find-generic-password` |
| Truststore passwords | **FIXED** (B4) | Was: plaintext in `profiles.json` and in a no-secrets export. Now keychain only |
| Legacy plaintext truststore passwords in `profiles.json` | PASS (new) | Moved to the keychain on load and removed from the file; the migrated TLS broker still connects |
| `ExportSettings(includeSecrets=true)` | PASS (by design) | Plaintext, file mode 0600 |
| DeleteProfile / DeleteBroker remove secrets | **FIXED** (B7) | Was: named-credential and truststore secrets left behind. Now all four kinds (named credential, truststore, SR, SR truststore) are removed, checked for both calls |
| Keychain unavailable → `secrets.enc` | FAIL | B6. Decrypted using only world-readable machine data |
| Secrets in logs (all test logs + config dirs grepped for unique markers) | PASS | 0 hits |
| **Resources** | | |
| Goroutines after stopping 10 observers, 3 consumers, 3 searches (×3 rounds) | PASS | 6 → 188 → 6 |
| **UI (Playwright via `wails dev`)** — screenshots in `screenshots/` | | |
| Add profile + plain broker, Test Connection | PASS | 01–02 |
| Unreachable broker shows an error | PASS | 03, `broker unreachable: … connection refused` |
| Second profile with a SCRAM broker; switch profiles (popover + ⌘K) | PASS | 04–05. Brokers scoped per profile |
| Browse topics = CLI list; filter | PASS | 06–07. The whole (scrolled) list must equal `kafka-topics.sh --list` |
| Create topic (4p/RF2 → CLI) | **FIXED** (B14) | 08. Was: missing from the list until a manual refresh. Now listed at once (asserted) |
| Produce key/value/header/unicode → console consumer | PASS | 09 |
| Produce tombstone from the dialog → console consumer shows null | PASS | 09b (after the B12 fix) |
| Stream shows the tombstone as "null (tombstone)" (row + detail) | PASS (new) | 09c (B18) |
| Search from the topic menu: Done, exact count (3) | **FIXED** (B8, B25) | 11c. Was: results pane never appeared without an open stream tab (B25) |
| Observe from beginning (200), filter (67/200), no group / no commits | PASS | 10–11 |
| Background tab and Settings view keep receiving | **FIXED** (B26, new test) | 11d. Two sessions; 3 records produced (CLI) while the first tab is in the background, 2 more while Settings is open. Back on the first tab: (7), last record shown |
| Export | SKIPPED | Native macOS save sheet can't be driven from the browser. Menu verified (11b); content verified by `export-check.mjs` |
| Consumer-group lag (100, per partition = CLI), members | PASS | 12 |
| Delete topic → CLI | **FIXED** (B14) | 13. Gone from the list at once (asserted) |
| Observe 60k: cap notice (perf spec) | **FIXED** (B15) | "showing latest 10,000 of 60,000 received" |
| Broker killed mid-stream: indicator (perf spec) | **FIXED** (B11) | Banner 0.5 s after the kill, naming `localhost:19093`; red dot on the tab (perf-03). No loss: 8,000 = log end |

## Bugs

Severity: **Critical** = unusable / data loss. **High** = wrong result an operator would act on.
**Medium** = feature broken, with a workaround. **Low** = cosmetic or UX.
Repro tests are in `e2e/backend/` (prefix `TestE2E_`).

| # | Sev | Summary | Repro | Expected | Actual | Suspected location |
|---|---|---|---|---|---|---|
| B1 | Critical (fixed) | Build broken on macOS/Linux | `wails build` | Builds | `cmd.SysProcAttr.HideWindow undefined` (Windows-only field, added in af46cb9) | `internal/tlsutil/tls_jks.go` `hideConsoleWindow`. **Fixed in `c3d5222`** (moved into `hide_windows.go` / `hide_other.go`) |
| B2 | High — **fixed `bf2c6aa`** | Topic config change reports success when the broker rejects it | `Topics_CreateAlterDelete`: `AlterTopicConfig(retention.ms="abc")` or an unknown key | Error shown | `nil`; config unchanged (`kafka-configs.sh`) | `internal/broker/meta.go` `AlterTopicConfig`: `_, alterErr := resp.On(topic, nil)` ignores the per-resource `Err` |
| B3 | High — **fixed `17aa5b6`** | Editing a broker keeps using the old connection | `Topics_UpdateBrokerTakesEffect`: point the broker at another cluster, refresh | New cluster | Admin calls (topics, groups, delete!) still go to the old cluster. UI polling keeps the pooled client alive indefinitely. Streams use the new config, so the app is split-brain | `app.go` `UpdateBroker` only calls `evictRegistry`. Needs `a.pool.Evict(brokerID)` + `a.metaCache.InvalidateBroker`. Same for `SetNamedCredentialPassword`/`SwitchBrokerCredential` |
| B4 | High — **fixed `17aa5b6`** | Truststore passwords stored in plaintext | `Credentials_NoPlaintextSecrets`; grep `profiles.json` | Keychain only (README: "never written to disk") | Broker and SR truststore passwords in `profiles.json` and in `ExportSettings(includeSecrets=false)` | `profile.TLSConfig.TruststorePassword` has JSON tag `truststorePassword`. `BrokerFormDialog.tsx` sends it; `AddBroker`/`UpdateBroker`/`ExportSettings` in `app.go` don't clear it. Use `json:"-"` or strip before save |
| B5 | High — **fixed `21d30d1`** | Offline partitions invisible | `Cluster_BrokerDown`: stop a broker hosting RF1 partitions | Offline = 2 | Offline = 0, and those partitions disappear from totals (30 vs 32) | `internal/broker/meta.go` `GetClusterStats`/`GetTopicMetadata`: `if p.Err != nil { continue }` skips exactly the `LEADER_NOT_AVAILABLE` partitions. Count them as offline |
| B6 | Medium | File-store fallback is not real protection | `KEYCHAIN=none … -run TestE2E_SecretFileStore` | Secrets protected, or a visible warning | `secrets.enc` decrypted by another process using only world-readable machine data. Fallback is silent (one WARN log line) | `internal/profile/secret_store.go` `deriveKey`/`machineID`. Tell the user and/or require a passphrase |
| B7 | Medium — **fixed `e90f942`** | Deleting a profile/broker leaves secrets in the keychain | `Credentials_NoPlaintextSecrets` (orphans), `Credentials_DeleteBrokerCleansKeychain` | All secrets removed | Named-credential, truststore and SR-truststore entries remain | `app.go` `DeleteProfile` (only `DeletePassword` + `DeleteSchemaRegistryPassword`), `DeleteBroker` (no named credentials) |
| B8 | Medium — **fixed `33acee4`** | Search never finishes | `TestE2E_Search` (7 of 8 cases) | `Done` after reaching end offsets | Spinner forever. A partition is marked done only when a record with offset ≥ end arrives; empty partitions and partitions whose last offset is end−1 never are | `internal/search/search.go` scan loop: compare against `end-1` and pre-mark empty partitions |
| B9 | Medium — **fixed `33acee4`** | MaxResults ignored | Search `payload` with MaxResults 5 on 60k | 5 | 19,952 | `search.go`: limit checked only after a whole fetch batch |
| B10 | Medium — **fixed `33acee4`** | Search can't find Avro content | Search `customer-0` on `e2e.avro` with SR | 100 | 0 | `search.go` matches raw bytes (base64 for non-UTF-8) and never decodes |
| B11 | Medium — **fixed `20355e8`** | Stream failures are silent | `Connect_UnreachableNeverHangs/StartObserver`; consumer without group ACL; UI broker kill | Error event / toast | Session returned, no messages, no error. Errors go only to `slog`. During a broker outage the UI shows nothing for 8 s | `internal/stream/observer.go`, `consumer.go` `pollLoop`: emit `fetch.Errors()` as an error event |
| B12 | Medium — **fixed `f853f06`** | Can't produce null keys or tombstones | `Produce_EmptyKeyIsNull`, `Produce_Tombstone` | Empty key → null (round-robin); empty value or a checkbox → tombstone | `Key: []byte("")` gives all keyless records one partition; never a tombstone. Bad for compacted/Debezium topics | `internal/broker/producer.go` `ProduceMessage`; `ProduceDialog.tsx` (add "null key" / "tombstone" toggles) |
| B13 | Medium — **fixed `20355e8`** | With SR configured, non-Avro binary is destroyed | `Decode_BinaryNonUTF8/with-registry` | Fall back to raw bytes when the schema id is unknown | 10/50 values become `[avro decode error…]`; original bytes unrecoverable. Keys: hex with SR, base64 without, no encoding flag | `internal/stream/manager.go` `buildDecode` |
| B14 | Medium — **fixed `1688a1f`** | Topic list stale after create/delete | UI `create topic` / `delete topic` | List updates | In every full UI run the new topic was missing, or the deleted one still listed (stats bar says "Topics: 9" while 10 are listed) until a manual refresh / 30 s TTL. The list is re-fetched immediately after the admin call, before the answering broker has applied the KRaft metadata change, and is then cached | `app.go` `CreateTopic`/`DeleteTopic` + `TopicsTab.tsx` `handleTopicCreated`/`Deleted`: retry until the topic is (not) present, or patch the list locally |
| B15 | Medium — **fixed `20355e8`** (indicator only) | Messages silently dropped beyond 10,000 | Observe the 60k topic | README: "50 000+ messages" | UI shows `(10,000)` with no hint that 50,000 were dropped; export only covers the buffer | `frontend/src/entities/session/model/store.ts` `MAX_MESSAGES = 10_000` |
| B16 | Low | CSV formula injection | `verify-export.py` | Cells starting with `= + - @` escaped | Written verbatim (`=HYPERLINK(…)` executes in Excel/Sheets) | `frontend/src/shared/lib/exportMessages.ts` |
| B17 | Low | Decoded key not exported to CSV | `verify-export.py` | | Only the raw key | `exportMessages.ts` |
| B18 | Low — **fixed `20355e8`** | Null vs empty indistinguishable | `Decode_TombstoneVsEmpty` | Flag | `""` for both key and value | `internal/stream` `KafkaMessage` |
| B19 | Low — **fixed `4d8b6cc`** | "Controller" wrong under KRaft | `Cluster_InfoMatchesBroker` | Quorum leader | Whatever broker answered metadata | `internal/broker/meta.go` cluster info (use `DescribeQuorum`) |
| B20 | Low — **fixed `33cc4fe`** | Misleading error text | Connect / Groups tests (`ERRMSG[…]` lines) | | Auth failures prefixed `broker unreachable:`. Produce to a dead broker: `context deadline exceeded`. Reset on an active group: `UNKNOWN_MEMBER_ID` (should say "group has active members") | `app.go` error wrapping; `ResetConsumerGroup` |
| B21 | Low — **fixed `d4de5d3`** | Topic config flags | `Topics_CreateAlterDelete` | | `ReadOnly` hard-coded false; `IsDefault` only for `DEFAULT_CONFIG` source, so broker-level values showed as topic overrides | `internal/broker/meta.go` `GetTopicConfig` |
| B22 | Low — **fixed `b1803cf`** | Topic list not virtualized | UI perf, 529 topics | | 69.5k DOM nodes, +70 MB JS heap; fine at 500, will degrade at thousands | `widgets/broker-dashboard/ui/TopicsTab.tsx` |
| B23 | Low — **fixed `96e9fac`** | Truststore handling leaks | Code + `$TMPDIR`; `TLS_TruststoreNoLeaks` | | A temp PEM dir is created on every TLS client build and never removed (6 left after the suite). The truststore password is on the `keytool`/`openssl` argv, visible in `ps` | `internal/tlsutil/tls_jks.go`, `internal/broker/factory.go` `buildTLS` |
| B24 | Low | Repo hygiene | Phase 1 | | 0 tests, broken lint script, 11 un-gofmt'd files, no CI build on macOS/Linux (which is how B1 shipped) | — |
| B25 | Medium — **fixed `33acee4`** | Search results invisible when no stream tab is open | UI `search finishes (Done)…` (found when B8 was fixed) | Results pane opens | Nothing appears; the search runs unseen. A fast search also finished before the pane subscribed, so its matches and Done were lost | `pages/main/ui/MainPage.tsx` shows the session area only for stream sessions; `SearchResultsPane` subscribed after `StartSearch` returned and only while its tab was active |
| B26 | Medium — **fixed `7bee008`** | Background stream tabs drop messages | Code review (Phase 6); UI `background stream tab and settings view keep receiving` | All sessions keep receiving | `StreamPane` subscribes to `stream:<id>` only for the active session; messages for other tabs, or for every tab while Settings is open, are emitted and lost. Consumer-mode Commit still commits what the backend fetched | `widgets/stream-pane/ui/StreamPane.tsx`. Subscribe per session (as `SessionTabBar` now does for status) |

## Performance

Built app = `build/bin/kafkalet.app`. Backend = bound `App` methods in-process. UI = the
`wails dev` URL in headless Chromium with the real Go backend. Production renders in WKWebView,
so UI numbers are indicative.

| Metric | Result |
|---|---|
| Cold start → first window (built app, 5 runs × 2 scenarios) | Median **0.35–0.44 s** (range 0.29–2.3 s; 1 of 10 runs had no window detected within 30 s) |
| Idle memory after 15 s (built app) | Go process **31 MB** footprint / 82 MB RSS, plus WebKit processes **~77 MB** footprint → **~110 MB total** |
| List 529 topics (backend) | Uncached **16 ms** median (10–25 ms), cached < 1 µs; cluster stats 9 ms |
| List 529 topics (UI) | Before B22: click broker → all 520 rows rendered **0.41 s**, 69.5k DOM nodes; filter keystroke **40 ms**; refresh **0.2 s**. After B22 (virtualized): list shown **0.15 s**, **36** rows mounted, all 520 reachable by scrolling; 12.9k DOM nodes; filter **16 ms**; refresh **53 ms** |
| Stream 60k (backend, incl. JSON encoding per event) | All 60,000 in **118 ms** (~510k msg/s, 20 MB JSON); RSS 21 → 63 MB peak |
| Stream 60k (UI) | First run: first row **3.1 s** after Start (event flood over IPC); count settles at the 10,000 cap after **3.7 s**. Go RSS 64 → 125 MB peak → 111 MB. JS heap 64 MB after. Final run (after batch 3): first row 0.08 s, settled 1.25 s. **This number is dominated by IPC and machine load**: an interleaved A/B, 3 runs each on a busy machine (load average 10–29), gave batch 2 2.1–7.4 s (mean 4.4) and batch 3 3.5–5.0 s (mean 4.2). No regression from B26 |
| UI responsiveness while ingesting 60k | Click → popover open **0.3–0.6 s** in quiet runs; up to 7 s in the loaded A/B runs, for both versions alike. Max frame gap 33 ms and 0 long tasks in every run, so the renderer is not blocked; the wait is the event flood. Scrolling the 10k list: max frame gap 33 ms |
| Broker SIGKILL mid-stream, backend (producer at full speed) | No loss (9,138/9,138), max stall **7.4 s** |
| Broker SIGKILL mid-stream, UI (200 msg/s, acks=all; killed at 10 s, restarted at 30 s) | No loss (8,000 = log end), max UI stall **8.3 s** (9.2 s in the final run). Before the B11 fix no indicator was shown; now the banner appears **0.5 s** after the kill |
| Goroutines across 16 sessions × 3 rounds | 6 → 188 → 6, no leak |

Not measured on the built binary: memory while streaming 60k inside the native WKWebView
window. Driving the native window needs macOS Accessibility/Automation permission, which I
did not request. The Go-side numbers above are from the same code; the renderer numbers are
from Chromium.

## Backend review (Phase 6)

Verified by tests:

- **No unintended writes.** Observer mode never joins a group or commits. Consumer mode has
  auto-commit disabled and commits only through `Commit`. The only writes (`ResetConsumerGroup`,
  `AlterTopicConfig`, create/delete topic/group, produce) are explicit user actions.
- **No hangs.** Every bound call against an unreachable cluster returns within ≤15 s;
  blackholed connections time out at 10 s.
- **No goroutine leaks.** Goroutines return to baseline after stopping observers, consumers
  and searches.

From reading the code (not all exercised):

- **Lifecycle**
  - `shutdown()` (`app.go:93`) stops searches and rate watchers and closes the pool, but
    never calls `streamMgr.StopAll()`. Consumers in a group don't leave cleanly on quit; the
    broker waits for the session timeout.
  - `stream.Manager.Stop` (`internal/stream/manager.go:196`) deletes the session but never
    prunes `brokerSessions`, so that map grows for the life of the app.
- **Context and errors**
  - Stream poll loops logged fetch errors and kept going, which caused B11 (fixed: errors
    and failed broker connections are now emitted as `stream-status:<id>` events).
  - Per-resource errors from kadm responses are ignored in `AlterTopicConfig` (B2) and
    partition errors in stats (B5). Other admin calls check them.
- **Consumer commit semantics.** `Commit` commits everything fetched and marked by the
  backend, not what the UI shows. The UI caps at 10k (and background tabs didn't subscribe
  before the B26 fix), so "Committed (N msgs)" can commit far more than N and more than the
  user saw. This is a footgun on production groups.
- **Throughput design**
  - One Wails event per message with no batching. The backend is fast (510k msg/s); the cost
    lands on IPC and the renderer (3 s to first row for 60k).
  - `ProduceMessage` builds a fresh client (idempotent producer, full handshake) per message.
    That's fine for manual produce but slow; it could use the pool.
  - `ListAllConsumerGroups` does one `FetchOffsets` per group (N+1).
- **Caching and polling**
  - The pool and MetaCache are not invalidated when connection settings or credentials
    change (B3).
  - The UI polls stats every 15–30 s, so pooled clients never reach the 2-min idle TTL.
- **Defaults.** `InsecureSkipVerify` is opt-in, good. The update check calls `api.github.com`
  on every start, with no opt-out. There is no per-profile read-only mode.
- **Secrets.** See B4, B6, B7 and B23.
- **Events emitted before the UI subscribes are lost.** Wails events are fire-and-forget.
  Search now avoids this by letting the frontend choose the session ID (B8/B25 fix). Streams
  still subscribe after `StartObserver` returns, but they also emit a status error repeatedly
  (every ≤10 s while it persists), so a first missed one is caught up.

## Missing features for a Kafka / Debezium operator

Effort assumes someone familiar with the codebase. All features follow the existing pattern:

- a Go package under `internal/`;
- thin `App` methods in `app.go` (regenerating `frontend/wailsjs`);
- config in `internal/profile/model.go`;
- a feature slice in `frontend/src/features/*` plus a dashboard tab in
  `frontend/src/widgets/broker-dashboard/ui/`.

| Feature | Effort | Files that would change |
|---|---|---|
| **Kafka Connect: config per broker** (Connect URLs, basic auth/TLS, password in keychain) | 0.5–1 d | `internal/profile/model.go` (`ConnectClusters []ConnectConfig`), `keychain.go`, `BrokerFormDialog.tsx`/`ConnectionFields.tsx` |
| **Connect: list connectors + status** (`GET /connectors?expand=status&expand=info`, worker ids, task traces) | 1.5–2 d | new `internal/connect/client.go`, `app.go` (`ListConnectors`, `GetConnectorStatus`), new `widgets/broker-dashboard/ui/ConnectTab.tsx`, `entities/connector/` |
| **Connect: restart connector / task** (`POST …/restart?includeTasks&onlyFailed`, `…/tasks/{id}/restart`) | 0.5 d | `internal/connect`, `app.go`, `features/connector-actions/` |
| **Connect: pause / resume / stop** (`PUT …/pause`, `…/resume`, `…/stop` on 3.5+) | 0.5 d | same as above |
| **Connect: view / edit config** (`GET/PUT …/config`, `PUT /connector-plugins/{class}/config/validate` before save, redact `*.password`) | 2 d | `internal/connect`, `app.go`, `features/connector-config/ConnectorConfigDialog.tsx` (JSON editor + validation errors) |
| Connect: offsets view/reset (Debezium source offsets, KIP-875 `GET/PATCH/DELETE …/offsets`, 3.6+) | 1 d | `internal/connect`, `app.go`, `ConnectTab.tsx` |
| **ACLs: list / filter** (`kadm.DescribeACLs`) | 1–1.5 d | new `internal/broker/acl.go`, `app.go`, new `widgets/broker-dashboard/ui/AclsTab.tsx` |
| **ACLs: create / delete** (`CreateACLs`/`DeleteACLs`, with confirm and preview of matched bindings) | 1.5 d | `internal/broker/acl.go`, `app.go`, `features/acl-edit/` |
| Read-only / "production" profile flag that disables every write action | 1 d | `profile/model.go`, guard in each write method in `app.go`, UI badges/disabled buttons |
| Create topic with configs (cleanup.policy, retention, min.insync) | 0.5 d | `internal/broker/meta.go` `CreateTopicRequest`, `CreateTopicDialog.tsx` |
| Group offset reset per partition / to offset / shift-by / dry-run preview | 1.5 d | `internal/broker/meta.go` `ResetConsumerGroup`, `ConsumerGroupsTab.tsx` |
| Export a whole topic / range to file from Go (beyond the 10k buffer, B15) | 1–1.5 d | new `internal/export`, `app.go`, `StreamPane.tsx` |
| Schema Registry browser (subjects, versions, compatibility) | 2 d | `internal/schema` (list/get), `app.go`, new `SchemasTab.tsx` |
| Protobuf / JSON-Schema SR decoding (Debezium often uses JSON or Avro, others Protobuf) | 2–3 d | `internal/schema`, `internal/stream/manager.go` `buildDecode` |
| Partition reassignment / preferred-leader election | 2 d | `internal/broker/meta.go` (`AlterPartitionAssignments`, `ElectLeaders`), `TopicInfoDialog.tsx` |
| Broker / topic dynamic config view and edit (cluster-wide) | 1 d | `internal/broker/meta.go`, `ClusterInfoDialog.tsx` |

## App source changes

Each fix is its own commit and touches only app source, so it can be cherry-picked onto
`main` without the `e2e/` directory.

- **`c3d5222` fix(tlsutil): restore macOS/Linux build by moving HideWindow into a Windows-only
  file (B1).** Removes `hideConsoleWindow` from `internal/tlsutil/tls_jks.go`. Adds
  `internal/tlsutil/hide_windows.go` (`//go:build windows`) and `hide_other.go`
  (`//go:build !windows`, no-op). Behaviour on Windows is unchanged.
- **`bf2c6aa` fix(broker): report broker errors from AlterTopicConfig (B2).**
  `internal/broker/meta.go`.
- **`21d30d1` fix(broker): count offline partitions instead of skipping them (B5).**
  - `meta.go`: `GetClusterStats` and `GetTopicMetadata` count/keep partitions with errors.
    `PartitionMetadata` gains `error`; leader is -1 when offline.
  - `TopicInfoDialog.tsx` shows "offline".
  - `wailsjs` models updated.
- **`f853f06` fix(produce): send empty key as null, add tombstone (B12).**
  - `producer.go`: nil key for an empty key; new `ProduceRequest.NullValue`.
  - `ProduceDialog.tsx`: "Tombstone (null value)" checkbox; the value field is not required
    when it is set.
  - `wailsjs` models updated.
- **`17aa5b6` fix(profile,app): keep truststore passwords out of profiles.json; drop stale
  clients on broker edits (B4, B3).** One commit, because both change `UpdateBroker`.
  - `internal/profile/store.go`: scrubs TLS/SR truststore passwords on every save and
    migrates plaintext ones written by older versions into the keychain on load.
  - `app.go` `AddBroker`/`UpdateBroker`: store an inline password in the keychain.
  - `app.go` `ExportSettings`/`ImportSettings`: no-secrets exports clear the nested
    passwords; import accepts old exports.
  - New `connectionSettingsChanged`: evicts pooled clients, the metadata cache and the SR
    client, and restarts a running rate watcher. Called from `UpdateBroker` and from every
    secret setter.
  - Behaviour note: stream sessions already running keep the connection they were started
    with.

Second batch (branch `fixes-batch-2`):

- **`20355e8` fix(stream): report stream failures, keep raw key/value bytes, show the
  view cap (B11, B13, B18, B15).** One commit, because all four change the same stream
  payload, poll loops and `StreamPane`.
  - New `internal/stream/health.go`. A franz-go `OnBrokerConnect` hook (dial/TLS/SASL
    failures never reach `PollFetches`) plus fetch errors become `stream-status:<id>` events
    `{state, error, since}`. The same error is re-sent at most every 10 s; the state clears
    after 30 s without failures. It does not clear on records, because with one broker down
    the others keep delivering and that would flap.
  - `KafkaMessage`: `key`/`value` are lossless (UTF-8 or base64). New `keyEncoding` /
    `valueEncoding` (`null`/`utf8`/`base64`/`avro`) and `decodeError`. `decodedKey` = Avro
    JSON, else hex for binary keys. When an SR decode fails the original bytes are kept.
    Behaviour change: with SR, `key` used to hold the decoded Avro key; that is now in
    `decodedKey` (the UI already displayed `decodedKey` first).
  - New `stream.NewRecordDecoder`, shared with search.
  - UI: status per session in the session store; `SessionTabBar` subscribes to every
    session's status (red dot + toast on a new problem); `StreamPane` banner. Message row and
    detail show "null (tombstone)" vs "empty", encoding badges and decode-error warnings. The
    header shows "showing latest 10,000 of N received" (B15: the cap itself is unchanged).
- **`33acee4` fix(search): finish scans, enforce limits per record, match decoded
  values; show results without a stream tab (B8, B9, B10, B25).**
  - `internal/search/search.go`: only partitions with records in [start, end) are consumed;
    one is done when its record at `end-1` arrives; empty ranges finish at once. MaxResults
    and MaxScan are checked per record. Matching runs on the decoded payload (Avro via SR).
    A scan that receives nothing for 10 s before reaching the end stops with an error
    instead of spinning (e.g. transaction markers at the end, broker gone).
  - `SearchMatch` is now `stream.KafkaMessage` (same fields as streams).
  - `SearchRequest.sessionId` (optional): the UI picks the ID, subscribes, then starts the
    scan (`features/topic-search/lib/searchEvents.ts`), so a scan finishing in milliseconds
    is not lost and hidden search tabs keep receiving.
  - `MainPage.tsx` shows the session area for search sessions too.
  - `wailsjs` models updated.
- **`1688a1f` fix(topics): topic list reflects create/delete immediately (B14).**
  `broker.WaitForTopicListed` polls until the topic is (not) listed, ≤5 s; `app.go` caches
  that listing, so the UI's re-fetch gets it. On timeout the cache is just invalidated.
- **`e90f942` fix(app): delete every keychain secret of a deleted broker or profile
  (B7).** New `deleteBrokerSecrets` (SASL, each named credential, truststore, SR, SR
  truststore) used by `DeleteBroker` and `DeleteProfile`.

Third batch (branch `fixes-batch-3`):

- **`96e9fac` fix(tls): load truststores without temp files or passwords on the command line
  (B23).** `internal/tlsutil/tls_jks.go`: `LoadTruststore` returns an `x509.CertPool`.
  `keytool -storepass:env` / `openssl pkcs12 -passin env:` read the password from
  `KAFKALET_TRUSTSTORE_PASSWORD`, set only in the child's environment; certificates are read
  from stdout. `broker/factory.go` and `schema/registry.go` use it.
- **`33cc4fe` fix(broker): say why a connection, produce or offset reset failed (B20).**
  - `meta.go` `classifyConnectError`: `authentication failed:` (SASL error codes, "is SASL
    missing"), `TLS problem:` (x509/TLS errors, franz-go's TLS hints) or `broker
    unreachable:`. The original error follows.
  - `ResetConsumerGroup` checks for members first (`DescribeGroups`) and refuses with "stop its
    consumers"; a member joining between check and commit gets the same advice.
  - `producer.go`: an `OnBrokerConnect` hook; a timeout with no successful connection is
    "no broker reachable within 10s" plus the dial error (or "still connecting to …", since
    the dial timeout equals the produce timeout).
- **`4d8b6cc` fix(cluster): report the active KRaft controller (B19).** `GetClusterInfo`
  sends `DescribeQuorum` for `__cluster_metadata` and uses its leader; falls back to the
  Metadata controller when the request fails.
- **`d4de5d3` fix(topics): show where each topic config value comes from (B21).**
  - `GetTopicConfig` sends `DescribeConfigs` directly (kadm drops `ReadOnly`).
    `TopicConfigEntry` gains `sensitive` and `source` (`topic`, `broker`, `cluster`,
    `static-broker`, `default`); `isDefault` = not set on the topic.
  - `TopicInfoDialog.tsx`: "override" / source / "read-only" badges, sensitive values
    masked, no edit for read-only or sensitive keys.
  - Side fix found on the way: the edit (pencil) button was `opacity-0
    group-hover:opacity-100` with no `group` ancestor, so it was never visible (it was still
    clickable). The row now has `group`.
  - `wailsjs` models updated.
- **`7bee008` fix(stream): keep receiving messages for background tabs and in settings
  (B26).** New `widgets/stream-pane/model/useStreamSubscriptions.ts`, called once in
  `MainPage` (before the Settings early return). Subscribes `stream:<id>` and
  `stream-status:<id>` for every session for its lifetime, one animation-frame merge for all
  sessions, paused sessions ignored. Replaces the active-only subscription in `StreamPane`
  and the status hook in `SessionTabBar`.
- **`b1803cf` perf(topics): virtualize the topic list (B22).** `TopicsTab.tsx` flattens
  pinned/group/ungrouped sections into one row model rendered with `@tanstack/react-virtual`
  (dynamic row measurement). The same model drives keyboard navigation, and the focused row
  is scrolled into view. The list is named "Topics" for assistive tech.

Everything else is under `e2e/`.

## Blocked / skipped, and why

- **Go 1.27 + Wails CLI v2.13.** The Wails CLI can't load packages with Go 1.27, so every
  Wails build/dev used `GOTOOLCHAIN=go1.25.5`.
- **npm.** Your `~/.npmrc` points at a private registry. The first build failed with E401
  until the token was refreshed. The Playwright lockfile is git-ignored because it records
  that registry's URLs.
- **UI export.** It opens a native save sheet that Playwright can't drive. The content is
  verified with the app's own export code instead (`export-check.mjs` + `verify-export.py`).
- **Native-window streaming memory.** Measuring it needs Accessibility permission (see
  Performance).
- **Event-emitting methods untestable in the backend harness.** `SwitchProfile`,
  `ImportSettings`, `SwitchBrokerCredential` and `StartRateWatcher` call
  `runtime.EventsEmit`, which can't be faked outside Wails. Profile switching is covered by
  the UI suite.

## Cleanup

- `e2e/scripts/down.sh` removes only the `kafkalet-e2e` compose project and its volumes.
- Keychain entries created by the backend suite are deleted in `TestMain`. Those from the UI
  runs are deleted by `e2e/scripts/ui-cleanup.sh`. After the last run
  `security find-generic-password -s kafkalet` finds nothing.
- The 520 perf topics have been deleted.
- `e2e/results/tmp/` holds the sandbox HOMEs and is git-ignored.
