# Native file scale measurement

`file_scale --size-mib N` measures exactly one input in one process. `N` is a
positive integer, bounded by the file protocol's representable size. Stdout
contains one JSON object on success. Help and errors go to stderr; failure has
a nonzero exit status. No `--samples` or `--warmup` options are provided.

The planned inputs are **32, 256 and 1024 MiB, each in three independent
processes**. An external measurement runner should build separately, record source
and executable identity, measures process CPU/RSS, repeats samples and retains
raw reports. This example does not build anything, collect percentiles, compare
an old implementation, or claim WAN, device, cold-cache or arbitrary-size
performance. An external process timeout is the runner's responsibility.

## Workload

1. Generate deterministic bytes using the documented SplitMix64 word-offset
   pattern and fixed seed. Sequentially write **every input byte**, update the
   expected BLAKE3 using one 256 KiB buffer, then fsync the input and its parent.
   No `set_len`, sparse fixture, whole-file `Vec` or whole-file read is used.
2. Open a SQLite Owner, attach its CAS, import via `Owner::files()` and compare
   the returned manifest with the generated identity. Independently stream the
   source blob and verify its entire BLAKE3 and length.
3. Mount the existing `lan::serve_ssh_loopback` with `AccessConfig` and the same
   CAS. Real Bearer-authenticated HTTP/Connect is used for readiness and all
   download RPCs. The fixed token exists only inside the synthetic fixture and
   is never included in the report.
4. Download into a second Owner-managed CAS using `FileClient`, await durable
   Ready, independently hash the destination, and close that Owner.
5. Download into a fresh resumable CAS. A wrapper holds **chunk index 1 after
   its real HTTP response has been decoded**. It does not hold a server
   handler. Wait for both this gate and the first persisted chunk's progress;
   explicitly cancel, await Cancelled, and close the Owner. Check that no blob
   was published and the partial file contains exactly the expected first
   chunk. No sleeps select the cancellation point.
6. Open a new Owner and FileStore at the same destination and resume through
   real HTTP. Assert the verified prefix was never requested again, the missing
   suffix was requested/received exactly once, and the final length and BLAKE3
   match. Close the reopened Owner.
7. Obtain an authenticated OpenRead ticket, then stream a 4096-byte tail Range
   and a 64-byte Range crossing the block boundary nearest the midpoint.
   Verify HTTP 206, ETag, Content-Range, Content-Length, complete body length
   and every payload byte. Capability URLs are never reported.
8. Await client/Owner shutdown and server join, check zero counters and CAS
   writer-lock release, drop retained transports, and explicitly remove the
   temporary directory. Cleanup is attempted even when a workload check fails;
   failures do not produce a success JSON report.

The source, full destination and resumable destination coexist during the
sample, as does the original fixture. Allow approximately **four times the
input size**, plus SQLite/manifest overhead. Reopen resets Owner/CAS handles,
not the OS page cache; the process itself does not restart inside a sample.

## JSON protocol, version 1

Top-level fields are:

| Field | Meaning |
| --- | --- |
| `schema_version` | `1` |
| `suite` | `"file_scale"` |
| `size_bytes` | Actual requested input size, `N * 1048576` |
| `parameters` | `chunk_size`, `manifest_page_chunks`, `download_concurrency`, `checkpoint_bytes`, fixture buffer, runtime threads, cancellation and Range inputs |
| `input` | Expected BLAKE3, actual written bytes, deterministic generator/seed and writing/fsync properties |
| `phases_ms` | One duration in milliseconds for every key listed below |
| `transfers` | Separate `full`, `cancelled` and `resumed` observations |
| `range` | Ticket size plus `tail` and `cross_chunk` HTTP measurements |
| `assertions` | Nonempty flat object of booleans, all true on success |
| `resources` | Observed counters, shutdown barriers and temporary-directory cleanup |
| `phase_boundaries` | Exact timing scope for every `phases_ms` key |
| `measurement_scope` | Transport, counter, memory, reopen and statistical limitations |

The fixed parameters are 256 KiB chunks, 256 hashes per page, eight concurrent
download chunks and 4 MiB checkpoints after the first persisted chunk. The
fixture checks the chunk size and measured concurrency/page bounds; declared
checkpoint configuration is not an fsync syscall count.

Phase keys:

```text
fixture_write source_open import source_verify server_ready
full_owner_open full_download full_verify full_owner_close
cancel_owner_open cancel_prefix_ready cancel_wait cancel_owner_close cancel_prefix_verify
resume_owner_open resume_download resume_verify resume_owner_close
open_read range_tail range_cross_chunk final_close tempdir_cleanup
```

Each transfer includes `requested_chunks`, `received_chunks`,
`delivered_chunks`, `received_bytes`, `delivered_bytes`, `duplicate_requests`,
`duplicate_responses`, `repeated_received_chunks`, `retried_requests`,
`verified_prefix_requests`, `max_in_flight`, `active_calls`, `active_chunks`,
`manifest_requests`, `manifest_page_requests` and `max_manifest_page_chunks`.
Successful full/resumed transfers also include `ready` and
`mib_per_second`. Cancelled/resumed observations include
`verified_prefix_bytes`; the cancelled observation includes `phase`.

These are **client-side observations of actual FileClient calls**, not server
packet counts, wire-byte counts or durable acknowledgements. A received chunk
has completed its real HTTP RPC and protobuf decoding. A delivered chunk has
been returned by the wrapper; the downloader may still buffer it behind the
blocked chunk. `max_in_flight` counts active chunk futures, including the
post-HTTP gate; it is not a TCP connection count. The observation state retains
only a bounded out-of-order window. The interrupted attempt retains at most
nine issued indices, so its overlap with the resumed attempt can be counted
without an input-sized index set.

`duplicate_requests` and `duplicate_responses` count repeats within an attempt.
`retried_requests` counts requests issued before cancellation and issued again
after reopen. `repeated_received_chunks` counts payloads fully received before
cancellation and received again during resume. Uncommitted prefetch may repeat;
`verified_prefix_requests` must remain zero. A resumed attempt fetches the manifest pages again and compares the validated
table with the persisted one before trusting and rehashing the retained prefix.

Range entries report `start`, `end_exclusive`, `status`, `content_length`,
`payload_bytes`, `frames`, `body_blake3`, `headers_ms`, `first_frame_ms` and
`complete_ms`. `first_frame_ms` measures arrival of the first nonempty HTTP
body frame, not display/render latency. The independent Range report includes
`io_counters: null`: this fixture's agreed API has no public FileHttp I/O
counter accessor, so timings alone are not presented as proof of bounded disk
work. Reader complexity is covered by the separate core contract tests.

Resource fields are `owner_instances`, `clients`, `servers_joined`,
`owner_calls`, `owner_watches`, `client_calls`, `client_watches`,
`buffered_bytes`, `file_calls`, `chunk_calls`, `resources_zero`,
`lifetimes_closed`, `managed_files_closed`, `writer_locks_released` and
`tempdir_removed`. The normal path has four Owner instances, one tracked
authenticated client and one joined listener. HTTP `Client::close` does not
acknowledge remote shutdown; the server join is checked separately. FileClient
calls do not increment Client's control-plane counters, so wrapper call counts
are checked separately. No Item receipt, selection state or SQL availability
record is synthesized by this CAS-only workload.
