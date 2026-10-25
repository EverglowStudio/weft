# Weft Apple discovery bridge

This Swift package publishes an existing Rust listener through DNS-SD and forwards
Bonjour/system path events to Rust. It opens no application connection, handles
no token/certificate, parses no workspace/node identity, and selects no route.
`PeerDiscoveryBridge` and `PeerServicePublisher` run on the main actor. Stop them
before closing the Rust session; isolated destruction also releases DNS-SD handles.

The package uses Apple's supported [DNS-SD API](https://developer.apple.com/documentation/dnssd/dns-service-discovery-c)
to advertise/resolve the already-owned TCP port. `NWPathMonitor` only emits a
network-change hint. The wire TXT uses [DNS-SD](https://www.rfc-editor.org/rfc/rfc6763)
length-prefixed `app`, `workspace`, `node`, and `generation` entries produced and
validated by Rust. TLS certificate hostname validation still applies to the SRV
hostname; the deployment must configure the advertised name's certificate.

The consuming iOS/Catalyst target must declare `NSBonjourServices` containing
`_weft-peer._tcp` and a user-facing `NSLocalNetworkUsageDescription`, and apply its
normal network sandbox capabilities. This package does not change app entitlements.

Integration sequence:

1. Create/register a Rust `PeerService` once per listener incarnation. Pass its
   `bonjour_txt()` bytes and the existing bound port to `PeerServicePublisher`.
2. Await Rust `RouteSession::begin_discovery()` and give the returned generation
   to `PeerDiscoveryBridge`. Start the bridge on the main actor.
3. Forward resolved events to Rust `DiscoveryEvent::bonjour_resolved`; map removal,
   path-change and failure events to the corresponding Rust enum. Preserve the
   generation, sequence, and complete service ID. FFI DTO conversion belongs to
   the consuming product's facade; this package does not depend on Aster bindings.
4. Submit to Rust synchronously. The bridge stores no pending event queue. If the
   Rust queue is full or closed, return false and surface `onFailure`; the bridge
   stops instead of dropping a removal or making an unbounded Task for each event.
   Parsing errors can be surfaced and rejected without claiming a route change.
5. On foreground/browser restart, stop the old bridge before asking Rust for a
   new generation. Persist Rust's verified route configuration snapshot as needed.

There are at most 32 live service resolvers, each scoped by service name, type,
domain, and interface. TXT is capped at 1024 bytes, hostname at 254 bytes, and
opaque service ID at 512 bytes before emission. DNS-SD continuously watches SRV/TXT
changes for those bounded handles; removal/stop releases them on their callback
queue. Sequence overflow, resource overflow, and sink backpressure stop discovery
and return a finite native error. They do not invalidate a working Rust connection.

Swift 6.2 or later is required for isolated destruction. Actual macOS/Catalyst/iOS
compilation, permission prompts, multicast discovery, sleep/wake, same-name devices,
and cross-device TLS behavior are pending Apple document app host integration. Formatting/parse
checks do not establish those behaviors.
