# Local import plugin

`weft-local-import` is a read-only native Unix provider for ordinary local files
and directories. It implements the public `weft-plugin-sdk::Plugin` API and runs
as a separate executable through `Server`. The plugin observes source files and
bounded sidecar fields; it does not publish CAS objects, write Items, consume
sidecars, or perform Trove ingest. FSKit host integration owns that integration.

The standalone Cargo workspace is excluded from the platform workspace. Its SDK
and test-host dependencies use `../../crates/weft-plugin-sdk` and
`../../crates/weft-plugin-host` from the same Weft checkout. See the published
[SDK contract](../../crates/weft-plugin-sdk/README.md). Integration requires the
Plugin SDK/host crates in that checkout; no sibling worktree is used. The integrating agent
generates the plugin's own lockfile and validates that dependency graph. The
platform lockfile is not part of this plugin workspace.

## Calling the provider

All three calls accept the same UTF-8 JSON `context`, decoded once per call:

```json
{"root":"/absolute/path/to/selected-directory-or-file"}
```

The object has only the required `root` field and is at most 8 KiB. Relative
roots, parent traversal, a selected symlink (including a trailing slash), and
nonregular roots are rejected. Canonicalization permits OS path aliases such as
macOS `/var` to `/private/var`. Descendants are opened relative to directory
descriptors with `NOFOLLOW` on every component; symlink entries are never
followed. Non-UTF-8 descendant names cannot be imported. No path read from a
sidecar is opened, and selecting one file does not grant access to its siblings.
The root selection comes from the trusted local host; IDs are not authorization
tokens and this process is not an operating-system sandbox.

1. Request `describe_only = true` with an empty `target` to obtain the selected root's `Target`. This
   represents an empty selected directory even when discovery has no children.
2. Discover with an empty target or a returned directory ID to list its immediate
   children. Each frame contains up to `page_size` children (1 to 128). Resume
   an interrupted stream with the last committed frame cursor. A selected regular
   file returns one final frame containing its entry and no children.
3. Walk directories by making separate discovery calls for their IDs. Empty
   directories remain records. The plugin never collects a recursive tree.
4. Describe a discovered ID again before reading if a fresh observation is needed.
   Pass the resulting whole `Target`, the same root context, and a byte range to
   Read. A successful discovery record already has a readable pinned version.

Every response and frame copies `Call.invocation` unchanged. The plugin leaves
instance IDs, leases, attempt fencing, admission, cancellation RPCs and cumulative
ACKs to the SDK and host. It never trusts or copies the invocation in the request
in place of the invocation supplied by `Call`.

## Identity, pages, and changes

IDs are opaque `local:v1:<root-scope>:<encoded-relative-path>` values. The scope
hashes the canonical root path, device and inode. An ID remains stable across
process restarts and content edits within the same selected directory. A rename
has a new path identity; selecting a different root or replacing the root inode
invalidates its IDs. Hard links at different paths are different sources. IDs
are neither CAS keys nor website identities.

Versions hash the observed device, inode, size, mode, nanosecond mtime and ctime.
These are local stat observations, not full-file hashes. Each directory cursor
binds the root, directory path and directory stat version to the last raw filename.
Creating, removing, renaming or changing the directory invalidates the cursor.
Mutation during a page rejects that page. Restart traversal from an empty cursor;
the consumer decides whether to retain, reconcile or discard earlier pages.
An edit to an existing child's contents does not necessarily change the directory
version. Each child's file version is checked separately when resolving/reading;
discovery is not an atomic snapshot of every child's metadata.

Pages sort raw filename bytes. To avoid a resident directory index, each call
scans the directory on disk and retains only the next `page_size + 1` names,
at most 129. This costs O(directory entries) per page and can be slow for very
large directories. Responses also have a conservative 512 KiB record budget,
so rich metadata can shorten a page below the requested count. The cursor still
advances without losing entries. No source list or cursor registry survives a
call.

Source problems are explicit records: `metadata.issue` identifies
`non_utf8_name`, `unsupported_entry` (for an opened nonregular entry), or
`unreadable` (including refused symlinks). Such a record has an empty version,
no size and no read capability. Other entries can still be discovered. Describing
a problem record fails with `FailedPrecondition`. An unreadable directory,
directory iteration failure, concurrent source change, or a path/record exceeding
the documented bound fails the page; it is never silently skipped. The last
successful cursor does not imply that the remainder succeeded.

## Range and cancellation contract

Read requires a regular-file target with the observed ID, nonempty version and
exact size. `offset` is absolute; `length: null` reads to EOF and a supplied
length must fit exactly. Overflow and out-of-bounds ranges fail. Files have no
8 MiB limit and are never read into one buffer.

The stream owns an open descriptor. Before and after each chunk it checks that
both the descriptor and a newly opened path still match the resolved version.
Replacing the path, modifying/truncating the file, or replacing the root fails
the read instead of silently switching sources. Even zero-byte reads and the
completion frame are revalidated. This detects normal filesystem changes, but
cannot promise a cryptographic snapshot against timestamp/inode reuse, malicious
metadata restoration, or a filesystem returning stale stat data. It does not
lock writers or make a full-file copy.

Each nonempty data frame is at most 256 KiB, starts at the current absolute
offset, and has sequence 1, 2, 3, ... . One empty `complete = true` frame follows
the exact range, then clean EOF. Empty files and zero-length ranges also produce
that completion frame. An error after data has been returned has no successful
completion; consumers must discard the partial candidate. Transport completion
is not a durable ingest receipt.

Reading is lazy: a new chunk is read only when the stream is polled, with no
provider prefetch queue. The SDK allows at most eight unacknowledged frames.
Blocking filesystem work has separate file and listing pools, each bounded by
the SDK process setting `WEFT_PLUGIN_SLOTS` (four by default). Calls
admitted by the SDK wait asynchronously for a permit when an abandoned OS worker
still occupies a slot. This wait starts no worker and exits with `Canceled` if the call is
cancelled or the provider closes; temporary slot occupancy is not a
`ResourceExhausted` response. Calls check their cancellation token between
filesystem operations, directory entries and chunks. Dropping a pending
call/stream cancels its worker at the next
checkpoint; completed but unconsumed bytes are discarded. An already running OS
filesystem syscall cannot be forcibly interrupted, so cancellation on a stalled
filesystem is limited by that syscall returning. `LocalImport::close()` cancels
and drains all owned work, including abandoned calls, and can be awaited again
if an earlier close future was dropped. The executable calls it after the SDK
server stops. A held, unpolled read owns a descriptor until that stream is dropped;
after provider close its next poll fails with `Canceled`.

## Sidecar observations

This parser was checked against file-store's
`crates/filemgr-media/src/media_download/downie.rs`, its `downie/local.rs`, and
same-stem grouping in `crates/filemgr-cli/src/local_ingest.rs`. It deliberately
supports only these actual format markers:

| Format | Recognition | Observed fields |
| --- | --- | --- |
| `downie4` | `__type` equals `com.charliemonroe.Downie.4.metadata` | `title`, `description`, first of `url`/`referer`/`referrer`, `authors` or `author`, `tags`, first of `uploadDate`/`upload_date` |
| `yt_dlp` | String `extractor` or `extractor_key` | `title`, `description`, first of `webpage_url`/`original_url`, first of `uploader`/`creator`, `tags`, `upload_date` |

For `dir/movie.mp4`, the only sibling candidates are `dir/movie.json` and
`dir/movie.info.json`. Two candidates that can be opened are ambiguous; a refused
candidate reports `unreadable`. Neither wins. An entry with the extension
`.json` (ASCII case-insensitive) is parsed as its own observation and stays an
independently discoverable/readable file. Selecting a single JSON file permits
parsing that file alone. No cover, subtitle, archive, third-party site export,
or legacy normalized `downie.v1` format is interpreted. Unknown fields do not
become product properties, and URLs are not fetched.

Within a directory selection, an independently readable subtitle with a matching
audio or video sibling publishes `{"companion":"subtitle"}` in
`Target.public_metadata`. A final language suffix on the subtitle is allowed.
Generic companion metadata files with a readable regular media sibling inside
the selected root publish `"companion":"metadata"` alongside an allowlisted,
bounded `local_observation` sub-object (`schema_version: 1`, `<= 4 KiB` serialized
JSON) covering `.nfo` (`"nfo"`), `ComicInfo.xml` (`"comic_info"`), `info.txt`
(`"gallery_info_txt"`), `.info.json` / `info.json` (`"info_json"`), and
`.meta.json` or recognized `<stem>.json` (`"json_sidecar"`). Paired media files
and (on macOS) files carrying allowlisted extended attributes (`kMDItemWhereFroms`,
`com.apple.quarantine`, `kMDItemAuthors`, `kMDItemDescription`, `kMDItemTitle`,
`kMDItemPixelWidth`, `kMDItemPixelHeight`) also publish `local_observation` bound
to `sidecar_blake3` (for sidecars `<= 64 KiB`) and `media_revision` (`Target.version`),
with credentials, ephemeral query tokens, quarantine flags/UUIDs, raw binary blobs,
and absolute paths stripped. Directories never emit `public_metadata`. All files
remain independently discoverable and readable.

`Target.metadata` is UTF-8 JSON with the exported `LocalMetadata` schema:

```json
{
  "schema": 1,
  "relative_path": "movie.mp4",
  "issue": null,
  "sidecar": {
    "source": "movie.info.json",
    "status": "parsed",
    "format": "yt_dlp",
    "version": "<sidecar-stat-version>",
    "fields": {
      "title": "Observed title",
      "description": null,
      "source_url": "https://example.test/watch/1",
      "authors": ["Uploader"],
      "tags": [],
      "published_at": "20260920"
    }
  }
}
```

`relative_path` is empty for the selected root and null for unsupported non-UTF-8
paths. `sidecar: null` means no candidate was found/allowed. A sidecar's `source`
is relative to the selected root; it is empty for a selected JSON root and null
when the observation is ambiguous. Its own version is separate from the media
version: changing just a sidecar does not invalidate the media's bytes. Describe the target again for a fresh sidecar observation.

Only `status: parsed` carries `fields`. Other statuses retain the media as a
readable file: `unsupported` for an unknown marker, `invalid` for damaged JSON or
wrong field types, `too_large` for a byte/field bound, `ambiguous` for two
candidates, `unreadable` for refused/inaccessible/nonregular sidecars, and
`changed` for a sidecar that changed during observation. Parsing never truncates
fields silently or deletes/reclassifies the sidecar file. Ordinary JSON content
can still be streamed regardless of its parser status.

Consumer mapping is explicit: use `Target.display_name` for the source filename;
`fields.title` may supply an import title, and the other fields are optional
bounded local observations. `published_at` is the original date string, not a
normalized timestamp. `source_url` is opaque observed text, not a verified URL,
website identity or fetch instruction. Authors and tags are not resolved product
entities. FSKit host integration must decide persistence, merge and provenance policy; this plugin
does not claim EAV or ingest support.

| Bound | Limit |
| --- | --- |
| Context / input cursor | 8 KiB each |
| Raw root-relative path / filename component | 1536 / 255 bytes |
| Discovery | 128 records; 512 KiB conservative record budget |
| Per-target serialized metadata | 12 KiB |
| Per-target serialized `public_metadata` (`local_observation`) | 4 KiB (`<= 8` sanitized URLs) |
| Sidecar / xattr probe input | 64 KiB, with at most one extra byte on sidecars to detect growth |
| Serialized parsed fields | 8 KiB |
| Title / description / source URL | 1024 / 2048 / 2048 UTF-8 bytes |
| Authors / tags | 16 × 256 / 32 × 128 UTF-8 bytes |
| Original publication date | 128 UTF-8 bytes |
| Data frame | 256 KiB |

Downie authors accept one string or an array of strings; yt-dlp provides at most
one uploader/creator string. Tags accept only an array of strings. A UTF-8 BOM is
accepted before sidecar JSON. The sidecar parser allocates only bounded input
and fields; it never loads the ordinary media file.

## Executable and verification

Register `PLUGIN_ID` (`weft.local-import`), `ARTIFACT`, and the executable path
with the public host. It supplies `WEFT_PLUGIN_SOCKET` and
`WEFT_PLUGIN_PROTOCOL_VERSION`. The binary validates the version and binds the
socket. `Server` supplies a fresh instance ID. The build script derives
`ARTIFACT` from the provider source, manifest and standalone lockfile when
present. This is a source fingerprint for registration, not executable attestation.

From the integrated Weft repository, set `CARGO_TARGET_DIR` to the host's existing
centralized cache and ensure no other build uses it during this command:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --manifest-path plugins/local-import/Cargo.toml --lib --test contracts --test process_contract -- --test-threads=1
```

The tests use real temporary directories/files and a real plugin child process
over a Unix socket through `weft-plugin-host`. They cover page continuation and
byte bounds, empty roots/directories, root and symlink boundaries, stable IDs,
changed sources, exact ranges, a 12 MiB stream, damaged/oversized sidecars,
cancellation and graceful process close. Lifecycle unit tests also verify that
dropped work cannot continue writing, a cancelled close retains joins, and permit
waiters resume or cancel within the configured worker limit without affecting
another healthy call.
No test publishes product data. The implementing worker prepares these tests;
the integrating agent must record actual execution results separately.

`context_ids_and_symlinks_cannot_escape_the_root` runs on every supported Unix
target, including macOS. Its context, ID, root and symlink assertions do not
require creating a non-UTF-8 filename. The separate
`real_non_utf8_filename_is_reported_without_a_readable_version` test requires a
filesystem that accepts raw non-UTF-8 names. It is explicitly ignored on macOS:
the observed APFS host rejects the fixture creation with `EILSEQ` (92), before
the provider runs. This is a fixture limitation, not evidence that the provider
handled such a real file. The test remains enabled on Linux and must run with
`TMPDIR` on a supporting Linux filesystem, rather than an APFS-backed host share.
The integrating agent records that Linux result separately; a macOS run does not
establish this real-filesystem contract.
