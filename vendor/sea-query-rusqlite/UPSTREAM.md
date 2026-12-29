# sea-query-rusqlite 0.8.0

- [Published crate](https://crates.io/crates/sea-query-rusqlite/0.8.0), SHA-256 `1ec6038023c8517c623e5bf9606b3c54d40bc8296bb6b2986040428dd84deddd`
- [Upstream source](https://github.com/SeaQL/sea-query/tree/f4f75ea470ce25572f3d3c856d6ebf1b10d6f62f/sea-query-rusqlite)
- MIT OR Apache-2.0. Both license files come from the repository root at that revision.

Cargo.toml pins rusqlite to 0.41.1 so SeaORM Sync and SQLx can resolve
a single libsqlite3-sys 0.39.1. Both Cargo.toml and Cargo.toml.orig retain
the author name and omit the email address. The fallible_uint feature and
Rust sources are unchanged.
