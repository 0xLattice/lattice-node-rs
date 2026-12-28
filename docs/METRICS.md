# Operator metrics

The authenticated loopback listener exposes `GET /metrics` and `HEAD /metrics`
using Prometheus text exposition 0.0.4. Use the same cookie authentication as
other operator routes. The public listener does not expose this endpoint.

The families match Swift node 7.1.1, but for its mining families
(`lattice_template_build_seconds`, `lattice_work_submission_seconds` and
`lattice_work_submissions_stale_total`), which this node does not have yet:

- `lattice_chain_tip_height`, with `validated` and `weighed` tiers;
- `lattice_overlay_peers`, counting authenticated overlay sessions;
- `lattice_mempool_transactions`;
- `lattice_chain_tip_advanced_timestamp_seconds`, `lattice_chain_blocked_on`,
  `lattice_chain_synced`, `lattice_chain_headers_synced` and
  `lattice_chain_jobs_queued`: the `sync` fields of `GET /status`
  ([RUNTIME.md](RUNTIME.md#what-a-chain-waits-on));
- `process_start_time_seconds`, captured once at executable startup.

The `lattice_chain_*` families have a sample for each hosted chain, and the
others only for `chain="Nexus"`. A value that does not exist yet, such as the
tip height of a chain with no blocks, has no sample. Weighed height comes from
the canonical header tip, not the maximum height of an arbitrary held fork.
In-process hosted links are not overlay peers.

Scrapes read published state without entering the actor mailbox. A scrape can
observe the previous completed actor turn while new work is in progress. The
peer count is published separately from the chain snapshot, as in Swift's
separate peer and metrics reads. No new validation or storage traversal runs
on the HTTP task.

`python3 tools/metrics-swift-check.py ../lattice-node` executes both real
renderers and compares three samples, all but their help texts, including
absent heights, label escaping, and `UInt64.max`. Transport tests cover authentication, methods,
content type, and public exclusion. The executable test mines a real fixture
block and verifies metric height advancement and a stable process start time.
These checks cover the metric surface, not complete node scheduling refinement.
