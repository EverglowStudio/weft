# Route validation opt-in acceptance entries

These entries provide opt-in checks, not evidence that a particular build has
passed PostgreSQL, Mihomo, or NAS acceptance. They do not download an
archive, install tools, create a database, create a namespace, or deploy a service.

## Isolated PostgreSQL contract

Set `WEFT_TEST_DATABASE_URL` privately to an existing, **fresh, disposable**
PostgreSQL database whose name starts with `weft_p06_`. The name must contain only
lowercase ASCII letters, digits and underscores. The URL may have no query, or
only `sslmode=disable`, `require`, `verify-ca`, or `verify-full`. Do not put a URL
literal in shared shell history or reports. The test creates the current schema;
it neither creates nor drops the database and must run alone against that database.

From the approved Weft source checkout:

```sh
CARGO_INCREMENTAL=0 cargo test --locked -j 2 -p weft-storage --features postgres --lib \
  routes::tests::postgres_durable_candidate_last_good_and_attempt_fencing \
  -- --ignored --exact --test-threads=1
```

This executes the same durable helper as SQLite's
`routes::tests::candidate_nodes_pool_selection_and_generation_survive_reopen`:
candidate persistence, readiness generation reservation without promotion,
last-good retention, stale readiness commit rejection, a second connection's
visibility, disabling both snapshots, explicit last-good restoration, reopen, and
persistent attempt fencing. It uses Store/SeaORM and synthetic route credentials.
It does not run an engine or claim PG concurrency/performance coverage.

## Pinned engine readiness only

On Linux amd64, provide the existing `WEFT_P06_MIHOMO_ARCHIVE` path. It must be
`mihomo-linux-amd64-v1-v1.19.31.gz`, compressed SHA-256
`d4304c546c3cddcb6fafd4b4fddb0ba1a95ffa36606fda56d75db2e59ad24114`.
Set `TMPDIR` to the approved private isolation directory.

```sh
CARGO_INCREMENTAL=0 cargo test --locked -j 2 -p weft-core --lib \
  routes::tests::mihomo::fixed_mihomo_archive_configuration_and_readiness \
  -- --ignored --exact --test-threads=1
```

This existing test checks the real archive, generated configuration, readiness,
permissions and close. Its synthetic node is not an external business/exit test.

## Real route matrix

Build from the intended Linux amd64 checkout with an explicitly selected
`CARGO_TARGET_DIR` (incremental disabled, at most two jobs):

```sh
CARGO_INCREMENTAL=0 cargo build --locked -j 2 -p weft-route --example route_matrix
```

Prepare these paths/values privately. Never use a production database or CAS:

| Variable | Required value |
| --- | --- |
| `WEFT_P06_MIHOMO_ARCHIVE` | Existing pinned gzip archive above |
| `WEFT_P06_SUBSCRIPTION_FILE` | Mode 0600 local approved YAML, at most 1 MiB; no subscription fetch is performed |
| `WEFT_P06_MATRIX_PLAN` | Mode 0600 JSON plan, at most 64 KiB; see `plan.example.json` |
| `WEFT_P06_RUN_ROOT` | Existing mode 0700 directory under the approved isolation root |
| `WEFT_P06_SOURCE_ID` | SHA-256 of the selected source bundle, including uncommitted files; a base HEAD is insufficient |
| `ROUTE_MATRIX_BINARY` | Absolute path of the Linux binary built above, normally `$CARGO_TARGET_DIR/debug/examples/route_matrix` |
| `ROUTE_MATRIX_NETNS` | Existing dedicated namespace path, e.g. `/proc/<isolated-container-pid>/ns/net`, **different from the launcher's namespace** |
| `ROUTE_MATRIX_REPORT` | New report path in a private acceptance directory |

The example plan is intentionally unusable: replace `.invalid` URLs, IDs, tokens,
expected exit addresses, JSON values and BLAKE3 range hashes using approved fixture
data. This runner does not discover accounts or read ambient credentials. Select
an HTTPS IP fixture returning a plain IP (`json_pointer: null`) or a JSON string
at the supplied pointer. Auth probes require nonempty, explicit header maps and a
successful expected body; 401/403 and any other non-200 response fail. Each response
is at most 64 KiB. Each range is 1..65536 bytes with an exact expected content hash
and Content-Range; the two ranges must have a gap. At least one CDN redirect must
occur. Supply a media playlist whose first URI is exactly the explicit segment
URL; nested/master playlists and automatic discovery are outside this entry.

Inventory is offline and prints only stable node IDs/revisions (no names, servers,
passwords or subscription URL). IDs use the fixed local subscription namespace
`p06-acceptance` and may differ from a host's production subscription namespace:

```sh
"$ROUTE_MATRIX_BINARY" --inventory
```

Use the **same node ID** for `node_id` and `comparison_node_id` for the required
same-node two-lease isolation witness. A separate, explicitly approved run may
use two different nodes and must set the second expected exit IP. Do not silently
run both matrices under one approval: one run has an aggregate
20-request/2-MiB/5-minute budget. Record the comparison mode in the evidence.

For a same-node run without an independently known exit IP, explicitly opt in by
setting `exit.baseline` to `true` and omitting both expected-IP fields (or setting
both to `null`). Keep the other plan fields and all their expected values:

```json
"exit": {
  "url": "https://approved-exit-fixture.invalid/ip",
  "baseline": true,
  "json_pointer": "/ip"
}
```

The driver rejects baseline mode with different node IDs or either fixed IP.
Without `baseline: true`, `expected_ip` remains required and no discovery occurs.
The launcher command and environment are unchanged. After acquiring lease A, the
driver makes one baseline GET through A's existing SDK transport, normal target
TLS and live-chain verification. It uses the same Http, Budget, nft quota and
deadline as the rest of the matrix; any redirect consumes another request.
The observed IP stays in memory for this invocation only. The original `exit_a`,
`exit_b` and `exit_c` GETs and exact IP comparisons all still run. A failed baseline
aborts the matrix and enters existing Owner cleanup; it is never retried or saved
as a success cursor. There is no resume or budget reset.

This mode checks exit stability during this run, with the existing selected-node
chain and no-direct-fallback assertions. It does not establish an independently
known exit identity. Reports mark `exit_baseline: true` at start and emit a separate
`exit_baseline` observation with `independently_known: false`; they expose only
the per-run keyed exit fingerprint, never the IP or key.

The complete fixed-IP matrix costs `16 + R` admitted target attempts, where `R`
is the total number of HTTP redirects. The mandatory Range redirect makes 17 the
minimum. Two once-redirected Range GETs and otherwise redirect-free HTTPS
responses cost 18; adding a redirect-free baseline makes 19. One additional
redirect makes 20.
Further hops fail at the existing admission cap. The 2-MiB aggregate IP quota,
270-second probe deadline and 300-second launcher limit are unchanged. Additional
provider or media discovery cannot be performed outside this budget.

Focused source contracts for the optional baseline are available on **Linux
amd64** (the example module is not compiled on other platforms):

```sh
CARGO_INCREMENTAL=0 cargo test --locked -j 2 -p weft-route --example route_matrix \
  matrix::tests:: -- --test-threads=1
```

These six contracts cover explicit opt-in, contradictory input rejection, one
observation using an existing budget, failure/exhaustion without retry, retention
of exact comparisons without cross-invocation reuse, and strict response parsing.
Their in-memory observer does not run an engine or claim real transport/NAS
coverage. Run the actual matrix through the existing launcher when
runtime/SDK/engine evidence is required.

The launcher needs existing Python 3, `nsenter`, `nft` and permissions to join and
manage this dedicated namespace. It rejects its own namespace. The binary/input
paths are resolved in the launcher's filesystem; DNS/resolver configuration must
already work from the destination namespace. No other workload may use it during
acceptance. Do not publish mixed or controller ports to the LAN, and do not pass
the host or an existing service/proxy namespace. Invoke from the source checkout:

```sh
umask 077
python3 crates/weft-route/examples/route_matrix/run-isolated.py \
  --netns "$ROUTE_MATRIX_NETNS" --binary "$ROUTE_MATRIX_BINARY" > "$ROUTE_MATRIX_REPORT"
```

Acceptance requires exit status zero, the driver's successful matrix and cleanup
summary, and a final `launcher_result` with `passed: true`. A prior successful
step or quota snapshot cannot override a later cleanup failure.

The wrapper enters only the supplied network namespace, installs one randomly
named nft table there, and removes only that table afterward. It never flushes
rules, touches other tables, or changes a container/network setup. `NO_PROXY=*`
and `no_proxy=*` are forced for the child. A shared named quota covers both
non-loopback input and output: 2,097,152 admitted IP bytes total, including the
engine's outer Trojan/TLS, DNS and retransmissions. Exhaustion drops packets and
fails the run. Loopback controller traffic is excluded. This is an IP admission
bound, not a claim that a remote sender or the physical link stops transmitting
when a packet is dropped. Quota counters and the binary SHA-256 are included in
the report. The [nft quota syntax](https://netfilter.org/projects/nftables/manpage.html)
is supplied here; availability on the intended NAS/kernel is **not yet tested**.
Missing support is a setup failure, never permission to run uncapped.

The driver also caps target-stream bytes below target TLS, admits at most 20 target
requests, and stops probes after 270 seconds to reserve cleanup time. Every HTTP
hop, nonce exchange and local no-fallback attempt counts. Controller/readiness
calls are local infrastructure, not target requests. The launcher limits the
whole child process group to 300 seconds; a forced stop is reported as failure
without claiming Owner reap. No retries or business replays are performed.

All business requests use `weft_route::attach_routes`, explicit `RouteSelection::Node`,
and the immutable `RoutePermit`/`RouteLease`. HTTPS uses the public SDK
`RouteClient::connect_tcp` SOCKS transport, rustls with normal target certificate
validation, and hyper HTTP/1.1. Redirects are followed explicitly and charged one
hop at a time, retaining the same lease and stripping supplied headers on an
origin change. This avoids unobservable redirect counts in the frozen SDK's
automatic-following reqwest client. The SDK's actual HTTP request API is exercised
separately with a dead mixed endpoint and a loopback origin trap under NO_PROXY;
this must fail without any direct origin connection. There is no curl path.

The sequence performs A's exit/API/auth/redirected ranges/playlist/segment/MTProto
requests, acquires B and its original MTProto socket, releases and reaps A, and
proves B can exchange another nonce on that same socket. It then disables B's
node, checks revoke/EOF/reap/new-acquire rejection, explicitly enables a new crash
scenario, acquires C, verifies its exit and nonce, and kills only C's verified
owned PID. Crash cancellation/reap/error retention through runtime and Owner close
must match the expected failure. No lease/client API is altered. No empty
controller snapshot or timed quiet period is accepted as proof of shutdown.

The MTProto probe uses the intermediate transport and an unencrypted envelope
for a `req_pq_multi` / `resPQ` nonce exchange. The fixture endpoint must
support that transport. The probe performs no login or auth-key exchange.

## Evidence and remaining boundaries

JSONL emits fixed step/error categories, lease/node/revision/generation, HTTP
status, positive live chain verification, exit fingerprints, request/byte totals,
per-lease cold-start duration, Linux VmRSS/VmHWM samples, and reap results. It
never emits input paths, raw URLs, response bodies, header values, controller
secrets, subscription text, MTProto nonces, or actual exit IPs. A per-run keyed
fingerprint correlates exit observations without publishing the key. Each lease
gets an exit probe; subsequent request records reference that same lease's exit
observation, **not** an independent IP observation by every provider. The chain
witness is taken while the target connection is live, before sending HTTP after
TLS or after a successful MTProto nonce reply. Absence is a failure, not a pass
inferred from an empty snapshot after teardown. New HTTP/SOCKS sessions require a
new tracker ID, while B's second nonce must retain the original tracker ID. The
metadata fields follow the pinned [Mihomo metadata definition](https://github.com/MetaCubeX/mihomo/blob/v1.19.31/constant/metadata.go).

RSS is per owned active child and its kernel high-water value, not whole-container
RSS, aggregate eight-engine RSS or a statistical benchmark. Cold start includes
runtime acquisition/validation/readiness; initial catalog validation is outside
that per-lease measurement. The production cost remains up to eight engines and
cold starts, with actual NAS RSS/latency pending. This matrix does not reproduce
the native handshake-before-tracker fixture, test every provider backend, or prove
SDK duplex drop semantics; retain the existing strong native assertions.
There is no positive reqwest HTTP-proxy CONNECT measurement in this
entry; its positive HTTPS matrix uses the SDK's SOCKS TCP API as described above.
The frozen runtime/client implementation and Cargo.lock are unchanged by
these acceptance additions; hyper's existing client feature is enabled for the
example, without introducing a new dependency version.

Failing runs still attempt runtime and Owner close. Private temporary config/DB
state lives only below the unique run directory. Incomplete cleanup keeps that
directory for explicit investigation; no global process kill,
database deletion, volume deletion or unrelated cleanup is performed. The
launcher's emergency kill targets only its own spawned session and is not a
substitute for a successful runtime release/reap assertion.
