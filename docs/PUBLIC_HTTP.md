# Public HTTP listener

The daemon accepts an optional `publicRead` socket address, for example
`"127.0.0.1:8081"` for local integration or an operator-selected public bind.
It is disabled when omitted. The ready event reports its actual address as
`publicRead`; the operator listener still requires a loopback address and cookie.
Both listeners stop on SIGINT/SIGTERM or host failure.

The public listener explicitly permits the implemented chain/block/transaction,
account, dictionary-witness, mempool, fee, peer and complete-volume reads. It does
not expose operator status, hosted configuration, pins, sweep, provider fetch,
serving-credit, mining, or child-author commands. Read responses allow cross-origin
access. Unknown routes and disallowed methods return 404; rate rejection returns
429 with CORS headers. Only `/health` accepts HEAD, matching Swift's explicit route.
Empty path components are normalized consistently for routing and rate billing.

`publicSubmit: true` additionally permits `POST /transactions` and POST CORS
preflight; it requires `publicRead`. This uses the ordinary `Submitted` admission
origin, capacity, validation and gossip. It does not journal the transaction as
local or grant local priority. No other mutation becomes public. Submit is off
by default. Public `/api/chain/info` reports this listener setting in
`acceptsSubmit`, including scoped child reads, rather than the private operator
backend's admission capability.

`publicReadRates` optionally overrides `listener` and `submit`, the ceilings in
requests/second for all reads and for all submissions (defaults 200 and 10; zero
lifts one). They hold one and two seconds of traffic. Neither is per client, and
`/health` spends none. Nonfinite and negative rates are configuration errors.

`GET /volumes?cids=a,b,...` answers up to 32 Volumes this node holds, within
4 MiB, each as `u16 root length | root | u32 archive length | archive`. One it
does not hold is left out, and is read by its own CID.

Root health bypasses every bucket and coalesces backend loads into a three-second
cache whose age starts when loading completes. A cancelled HTTP waiter does not
cancel the shared load; a focused cancellation test checks this boundary. Failed
Rust backend snapshots are cached as 503 for the same TTL to bound retries. Other scoped health reads use the
bounded request path. Health currently requests the Rust host's status through
its serialized actor; unlike Swift's storage snapshot it is not yet independent
of consensus scheduling. Requests have existing body/response caps and deadlines;
64 concurrent noncached requests bound admission to the backend.

Successful CID-bound transaction, account-at-block, block, block-membership,
volume and genesis reads carry `public, max-age=31536000, immutable`. Latest/height
block selection, transaction inclusion, live accounts, chain info/spec/endpoints,
children, mempool, fees, peers and dictionary state carry `public, max-age=3`.
The authenticated JSON read surface shares this policy. Error responses and
submissions receive neither successful-read policy; in particular, missing
content and unavailable health snapshots are not advertised as cacheable success.
The server-side health failure TTL described above still bounds retries.

## Validation

`tests/public_rate.rs` covers the two budgets and `tests/public_api.rs` the
listener.

`tests/public_api.rs` uses real TCP HTTP to check operator route isolation,
CORS, forwarding-header non-authority, shared health loading, opt-in submit and
separate listener budgets, all public JSON cache classes, error/submit cache
exclusion, and per-listener submission capability. `runtime_cli` launches the actual binary with both
listeners, checks public reads without a cookie, mines fixture work via private
RPC, shuts down and restarts from durable state.

`tools/public-node-integration.py` builds and copies immutable binaries, checks
source fingerprints before/after, and runs an actual localhost daemon. A forged
public transaction is refused; a signed transfer is accepted, mined through
private RPC, read through public account routes, and checked after bootstrap-free
restart. Public operator routes remain inaccessible. The report is
`target/public-node-integration/report.json`; no fixture admission facts are
injected.

The public volume route first serves held archives, then retrieves from Ivy
providers without pinning or persisting the result. `publicReadFetches` defaults
to 4; the effective distinct-CID limit also reserves half the node's 128 MiB
content budget at the 64 MiB archive cap (currently one remote fetch). Zero
disables remote capacity. Concurrent requests for a CID share the task and one
archive buffer, including after a waiter disconnects. The coordinator has no
completed-result cache. Busy capacity/stopping returns 503 with `Retry-After: 1`;
unserved or invalid content returns 404. CID and volume validation precede
encoding. Fetch tasks have a 30-second wrapper deadline. The host cancels abandoned
operational fetches before draining queued work or admitting replacement commands;
Ivy receives cancellation before a replacement retrieval. Consensus work is never
cancelled by an HTTP disconnect. Canonical CID spelling and hosted chain scope
are checked before local lookup or network retrieval.

Explicit `publicReadUrl` advertisement and child endpoint discovery are now
implemented; see [READ_ENDPOINTS.md](READ_ENDPOINTS.md). The listener address is
never used to guess the advertised URL. An independent storage health snapshot
remains work.
No public deployment or Internet load test has been performed.

## Connections

The public listener holds 512 connections at a time and the operator listener
for other machines 64, or a quarter and an eighth of the open files the system
allows the node where that is fewer; more wait. One without a whole request for 15 seconds,
or that takes nothing of its answer for 75, is closed. The loopback operator API has no such bound, so that it
answers whatever strangers do. On Unix the node raises its own limit of open
files at start, as far as the system lets it, up to 10240.
