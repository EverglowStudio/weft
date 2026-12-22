# Remote document heartbeat release sampler

Use two disposable platform checkouts with their own dependencies and lock
files. The old checkout must point at `562e6459`. The output directory must
not already exist.

```sh
python3 "$SAMPLER" weft "$OLD" "$NEW" "$RESULTS" --justfile "$WORKSPACE/justfile"
```

The paired sampler temporarily appends this ignored test to the documents
integration suite and inserts relaxed frame/byte counters into its actual
MessagePort response pump. It restores the files after building. Use
`--probes PATH` if the candidate checkout predates these fragments. Keep
these checkouts exclusive until sampling ends.

The fixture opens a real owner, remote client and document session with a
64 KiB body, then consumes two first frames. Both versions retain a liveness
reader. The display uses the baseline's `states()` and the candidate's
`changes()`, matching the production consumer change. They are equivalent
for visible edits and closure, intentionally different for idle heartbeats.
After sampling a real edit must reach the display and close must release the
two watches.

One warmup and six measured 2.2-second windows per process are the defaults.
Three pairs run old/new, new/old, old/new. JSON contains raw observations,
p50, nearest-rank p95, range, sum and population standard deviation. Use
`--samples 20` for more tail observations. Short-run p95 equals the maximum.
Compare bytes and frames per observed second as well as window totals.
A window can contain multiple heartbeats.

* `encoded_bytes` and `wire_frames` count complete serialized responses,
  including protocol framing and both metadata and body streams. This is
  a MessagePort RPC measurement, not an HTTP or TLS byte estimate.
* `projections` is the liveness sequence delta. Both versions increment
  it once per document projection. It does not count body allocations.
* `duplicate_frames` counts redundant full display frames after slow-reader
  coalescing. The required liveness frame is excluded.
* `reader_poll_ns` measures fetching both readers. `elapsed_ns` is the
  observation window, not reducer or transport latency. Neither includes
  native rendering. Whole-process peak RSS includes startup, the SQLite
  owner, transport and teardown. Allocation counts are unavailable.
