# weft-route

The native host owns its route catalog and leases. Each host can import the
same HTTPS subscription with its own engine configuration. The host selects
a route explicitly, acquires a lease for the download, honors revocation and
releases the lease before calling `RouteRuntime::import_subscription`.
Local Connect `Refresh` cannot carry a route selection or lease. It returns
`FailedPrecondition` before any network access, even when direct routing is
enabled.

Node IDs use the original feed labels. Import replaces labels containing URLs,
feed query tokens, proxy passwords or server names with their node IDs. Local
`List` leaves these labels empty and checks previously stored names as well.

When attached without an engine, the runtime stores imported nodes disabled.
Reimporting a feed preserves the direct switch, node IDs and existing listener
ports. The local `List` method shows disabled nodes after outstanding leases
drain and the candidate becomes active. Restart accepts disabled catalogs.
An enabled proxy in either the active or pending catalog blocks startup and
leaves both catalogs intact.

Only an explicit direct request can obtain a lease on this host, and only
while direct routing is enabled. Enabling a proxy, staging an enabled proxy
or requesting a node or pool returns `Unavailable`.

With an engine, new nodes start enabled and existing nodes retain their
enabled state across refreshes. The engine validates every nonempty catalog
before activation, including catalogs with all nodes disabled.
