# Workspace peers and routes

`PeerService` binds a configured `PeerScope` to `Owner::identity()` and one fresh
service generation. Construct it once per listener incarnation, compose its
router with the application router, and publish its `bonjour_txt()` on the same
already-listening port. The service must be behind the existing
`lan::serve_lan_service` or authenticated loopback/reverse-proxy access boundary.
It rejects proxy routing headers. An identical workspace name is never proof of
trust; HTTPS chain/name verification, the configured bearer token, scope, stable
node identity, and the advertised service generation all remain mandatory.

## Integration

`weft-core/src/lib.rs` exports `peer`, and `weft-core/build.rs` includes
`../../proto/weft/v1/peers.proto` in its generation inputs.
No dependency or schema changes are needed. Register the service explicitly in
the application host, rather than generating a fresh service generation in the
generic platform router:

```rust,ignore
let identity = PeerService::new(owner.clone(), scope)?;
let router = identity.register(application_router);
let service = weft_core::rpc::configured_service(router);
// Pass service to the existing authenticated server and publish identity's TXT.
```

Persist `RouteConfig` in the host's private configuration. It contains the scope,
execution target node, LAN pairing ID, optional cloud pairing ID and **cloud's
own** stable node ID, plus up to seven cached LAN origins. TLS trust and bearer
credentials are loaded by ID from the existing pairing store. Neither this
configuration nor discovery invents trust, chooses a new execution target, or
adds a second persistence owner. Credentials are loaded at session open; changing
or disabling them requires closing and reopening the session.

Open the local database using `Owner::open_with_route(database_url, &config)`.
This reserves the two pairing IDs **before** restoring fixed-address Item sync
loops, preventing an unverified startup connection. Other pairings retain their
existing behavior. `item_pair` and `via_pair` reject the reserved IDs. Then call
`RouteSession::open_with_item_sync(&owner, config)` to synchronize organization
and selected bodies through each verified route:

```rust,ignore
let owner = Owner::open_with_route(database_url, &config).await?;
let route = RouteSession::open_with_item_sync(&owner, config).await?;
// Local Item/body edits now replicate after a route passes identity verification.
// Forward discovery events to route and consume its typed watch as needed.
route.close().await?;
owner.close().await?;
```

Only one route session can own these IDs; close releases
the reservation for a new session, while the Owner keeps the fixed-address paths
disabled. Both route entry points reject an Owner opened with ordinary
`Owner::open`. `RouteSession::open` provides route selection alone for other
consumers; it does not start Item replication.

The Item composition passes `RouteLease::client()` into the existing organization
and selected-body cycles. They borrow that same cancellation lifetime and never
create an independent Client. Identity verification completes before either
cycle starts. Retirement cancels the Client and drops both cycles before closing
the connection and starting the replacement generation. A failure in either
cycle retires both; only the route worker reconnects and verifies identity again.
`Connected` means the route passed verification, not that Item replication has
caught up. Already admitted remote transactions may finish after cancellation;
durable Item/body receipts handle replay without resubmitting user commands.

`watch()` is a one-slot, coalescing typed status stream. `current()` returns a
verified `RouteLease` and its existing `Client`. Clones share cancellation; never
use `Client::independent()` to keep a retired route alive. A failed business call
can use `report_failure(lease.generation, error)` to wake selection. Old failure
reports cannot retire the new route. The last typed failure is retained across
fallback, and Closed/Failed is terminal. Transport errors contain no raw URL,
token, certificate, database parameters, or server-provided message.

Each successful LAN connection adds its verified origin to a bounded cache.
After a Connected update, the host persists `configuration()` explicitly; on
restart it supplies this snapshot and the existing pairing database to `open`.
No discovery data is persisted automatically. Cloud outages, browser restarts,
and service removals retain configured/cached origins and a still-healthy LAN
connection. The cloud Client identifies the cloud node, while every lease's
`target_node_id` remains the original execution node. Callers retain Item and
command identities across route switches and handle unknown write outcomes;
this module never retries business operations.

## Discovery and lifetime

Call `begin_discovery()` before starting each browser and pass its returned
generation to the Apple bridge. Forward resolved facts through
`DiscoveryEvent::bonjour_resolved`, which parses TXT in Rust, or submit typed
events directly. Browser events carry a strictly increasing sequence number and
full service identity (name/type/domain/interface), not a display name. Old
browser generations, old sequences, changed/removed candidate revisions, and old
lease failures are fenced. A new discovery hint never replaces a healthy LAN
Client. Even a same-name service with another node/workspace cannot replace the
cached matching candidate.

Stop the native bridge, await `RouteSession::close()`, then close the Owner.
Owner cancellation also stops the worker, and a repeated session close retains
its result. The worker owns and joins one task; pending HTTP futures are dropped
and Clients closed before completion is published. HTTP Client close does not
provide a remote cleanup acknowledgement. Dropping the session requests cleanup;
explicit close is the completion boundary. Panic-abort/process termination cannot
promise cleanup.

| Resource | Bound |
| --- | --- |
| Candidate services, including configured LAN/cloud seeds | 32 |
| Addresses per candidate / configured LAN seed | 8 |
| Pending input commands | 32; synchronous overflow error |
| Pending connection or health probes | 1 |
| Identity RPC deadline / response size | 3 seconds / 2048 bytes |
| Healthy route probe interval | 2 seconds; path hints may wake it |
| Cloud-to-LAN probe spacing | At least 5 seconds |
| Retry delay | 500 ms exponential, capped at 30 seconds |
| TXT / opaque service ID / origin | 1024 / 512 / 2048 bytes |
| Scope/node/generation component | 128 ASCII identifier bytes |
| Retained status values | 1 per receiver, no unbounded event log |
| Item sync when enabled | One organization cycle and one selected-body scheduler per lease |

The connection worker retries until closed, using bounded delay and resources.
It does not clear LAN candidates when cloud fails. A rejected hint leaves the
verified connection intact. Authentication failures do not enable plaintext;
HTTP is supported only for an explicitly configured numeric SSH loopback pairing.
Bonjour only supplies HTTPS origins and cannot retarget an SSH pairing.

## Files

Paths are relative to the Weft repository root.

| Files | Responsibility |
| --- | --- |
| `crates/weft-core/src/peer/{mod.rs,config.rs,discovery.rs,runtime.rs,service.rs,README.md}` | Route API, validation, discovery facts, connection and sync lifetime, identity RPC |
| `crates/weft-core/src/{service.rs,pairing.rs}` | Reserve route pairing IDs before fixed-address sync restoration |
| `crates/weft-core/src/{item_sync.rs,item_body_sync.rs}` | Compose organization/body cycles on the verified Client |
| `crates/weft-core/tests/peer_routes.rs` | Real authenticated HTTP/TLS and Item replication contracts |
| `proto/weft/v1/peers.proto` | Scoped stable-node and service-generation handshake |
| `apple/WeftPeerDiscovery/{Package.swift,README.md,Sources/WeftPeerDiscovery/PeerDiscovery.swift}` | Apple DNS-SD/path events and bounded system bridge |
| `crates/weft-core/{build.rs,src/lib.rs}` | Parent-owned protocol generation and module export integration |

## Verification

After the integration wiring, the parent runs the relevant CI selection and
`cargo test -p weft-core --test peer_routes --locked` with at most two build jobs
and `CARGO_INCREMENTAL=0`. The executable contracts use the production TLS/token
server, generated Connect RPC, production PeerService, and actual TCP listeners.
Fixtures cover fallback/recovery with a five-second switchback floor, offline
cloud, persistent pairing/config reopening, wrong token/certificate/hostname/
scope/node/generation, same-name services, late HTTP replies/browser events,
stale caller failures, bounded caches, and close during a pending TLS handshake.
A separate small unit test checks the 30-second backoff cap.

Three additional TLS contracts exercise the Item composition: metadata/body
remain local while identification is pending; edits after verification replicate
in both directions; switching to cloud stops both old sync domains while the old
LAN Item endpoint remains reachable; valid TLS/token with the wrong stable node
cannot start either domain. The tests mutate local Owners and observe peer data
without manually copying batches or using direct RPC writes as a sync substitute.

`service.rs` and `pairing.rs` contain the small Owner initialization/reservation
integration; the parent must retain it when integrating concurrent changes.
`item_sync::sync_client` composes both borrowed `cycle_client` entry points.
`item_body_sync::cycle_client` wraps the existing `run` scheduler; it does not own
reconnection or connection cleanup. The fixed-pairing wrapper still owns and
closes the Client it creates.
These tests have been prepared but not built or executed by the identity-verified routing worker.
Apple DNS-SD and different-device LAN/cloud behavior remain actual-host acceptance
work. They are not established by Rust socket fixtures or by Swift parsing.
