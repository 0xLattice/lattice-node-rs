# Root platform runtime

The Rust node has a runnable root and hosted-child actor, authenticated Ivy TCP,
a cookie-protected loopback HTTP listener, and a process CLI. Two actual daemon
processes have mined merged root/child genesis and successor blocks, synchronized
proof-backed children, checked balances, and recovered both levels after restart.
The full Swift explorer/content/operator API,
some public read cache/scheduling details and distribution remain incomplete.

## Configuration

Run `cargo run --locked --bin lattice-node -- --config node.json`:

```json
{
  "directory": "data",
  "identityKey": "identity.key"
}
```

That runs the public Nexus chain: its genesis and seeds are built in, the
overlay listens on port 4001 and the RPC on 127.0.0.1:8080. `"seeds": []` means
no peers, and `LATTICE_FORBID_DEFAULT_PEERS=1` refuses to start on the built-in
ones. Another chain names its `genesisCid` and `bootstrapFiles`.

Paths are relative to the configuration file. A bootstrap file is an array of
Cashew `SerializedVolume` JSON objects (`root`, `entries` mapping CIDs to byte
arrays). The host checks content and executes actual root-genesis validation;
supplying a CID does not establish trust in arbitrary bytes. Existing databases
can restart with an empty `bootstrapFiles` list. The data directory is locked
against simultaneous writers.

The Ed25519 identity is created privately when missing, or read from 32-byte
hex / a Lattice key JSON object's `privateKey`. A seed is
`{"publicKey":"<64 hex>","host":"127.0.0.1","port":7447}`. The ready line
prints RPC/overlay addresses and the public key; it never prints secrets.
Port zero permits an ephemeral port for integration tests.

`minRelayFee` defaults to `1`, matching the Swift daemon; explicitly set `0`
for a zero-fee local fixture. The core library retains its separate default.

`state` accepts `all`, `tip`, or `none`; `blockBodies` accepts `all` or `none`.
Both default to `all`. Authenticated `POST /sweep` performs retention maintenance
and removes unretained volumes, returning `{"removed": n}`. With `state=none`,
swept data can make offline account reads unavailable. Mode changes preserve
existing permanent pins. See [RETENTION.md](RETENTION.md) for semantics and the
six-mode daemon validation record.

Optional `publicRead` binds a separate public read listener; `publicSubmit`
(default false) enables ordinary transaction submission there. `publicReadRates`
configures independent arrival budgets. See [PUBLIC_HTTP.md](PUBLIC_HTTP.md)
for exact routes, validation and remaining gaps. No public listener is opened
by default.

`peerSearchInterval`, `peerTarget`, `peersBeforeSeeds`, and `announceLifetime`
configure hosted discovery (defaults 600 seconds, 8, 2, and 1200 seconds).

The RPC address must be loopback. A new mode-0600 cookie is atomically written
at `data/.cookie` on startup (override with `cookieFile`). Clients send
`Authorization: Basic base64(file contents)` or `Bearer <token after colon>`.
Normal shutdown removes only this process's cookie, leaving a newer owner's
cookie intact. SIGINT and SIGTERM stop the HTTP listener and host.

## Current RPC surface

- `GET /health`: unauthenticated process health.
- `GET /status`: the fields of `/health`, `version`, `startedAt`, for Nexus
  also `templateDigest` and `revision`, and `sync`
  ([What a chain waits on](#what-a-chain-waits-on)).
- `GET /hosted-chains`: hosted child paths in parent-first order.
- `POST /hosted-chains`: replace the hosted configuration using `hostChain`,
  `premineTo`, `genesisTransactions`, `chainPeer`, and `policyModule` arrays,
  matching the Swift flag-shaped request. Unhosting keeps durable facts.
  The same fields are accepted in CLI JSON; file paths there are relative to
  the configuration file. Operator POST paths are relative to the process.
  Configuration files are limited to 4 MiB each and arrays to 256 entries.
  Desired hosting is reapplied at startup, not implicitly persisted by the node.
- `POST /stop`: stops the node as a signal would; answers 202 first.
- `POST /restart`: stops the node the same way with exit status 75, on which
  its process manager starts it again. 409 when its settings as they are on
  disk would not start it, or when a stop or restart is under way.
- `POST /wipe` (`--root` only): a restart that deletes the chains' data before
  the storage is opened. The identity, the settings and `specs/` stay.
- `GET /logs`: the end of the node's log as text, `?tail=` lines of it (200).
  What it says goes to standard error, with the time; the last 10000 lines
  since its start are kept in memory for this, and no file is written.
- `GET /disk`: bytes on disk of each part of the storage, and the free space.
- `GET /mining/events`: server-sent events, one when newer work is worth fetching.
- `POST /mining/templates`: `{ "recipients": [] }` or the supported root
  recipient/minimum-work plan. The search target is separate from the block's
  scheduled target.
- `POST /mining/work`: `{ "workID": "...", "nonce": 0 }`. Work must pass
  actual admission and durable execution before successful completion.
- `POST /transactions`: the platform signed-transaction payload.

- Root reads: `/api/chain/info`, `/api/chain/spec`, `/api/chain/genesis`,
  `/api/chain/children`, `/api/peers`, `/api/mempool`, `/api/fees`,
  `/api/block/latest`, `/api/block/:height-or-CID`, `/api/blocks`,
  `/api/block/:CID/transactions`, `/api/block/:CID/children`,
  `/api/transaction/:CID`, `/transactions/:CID`, `/accounts/:owner` and
  `/api/state/account/:owner`. Integer DTO fields follow Swift decimal strings.
- `/api/deposits`, `/api/deposit-state`, `/api/receipt-state`: targeted CAS
  dictionary witnesses anchored to the executed tip, including authenticated
  absence. Pagination resolves only the requested trie window.
- `GET/POST /pins`, `DELETE /pins/:CID`: durable operator retention, validated
  optional base64 entries and renewed provider advertisements.
- `GET /volumes/:CID`: bounded binary complete-volume archive;
  `GET /fetch/:CID`: Ivy provider retrieval with validated base64 entries.
- `GET /serving-credit/:peer`, `POST /serving-credit`: persistent Tally credit.

HEAD is supported for GET routes. Unknown routes return 404. Read routes retain
queries, including first-value duplicate query semantics. Bodies are capped at
1 MiB, except pin requests at 2 MiB. Binary volumes are capped at 64 MiB; JSON
responses at 4 MiB, except volume fetches and dictionary witnesses at 96 MiB
(to accommodate bounded base64 data). There is a 15-second body read timeout,
64 concurrent slots and a 30-second host-response deadline.
A timed-out request may already have reached the host: clients must inspect
state before retrying a mutation. The current host is serialized and does not
promise scheduling fairness for expensive validation jobs.

Origins are denied by default, including on health. `allowedOrigins` is an
exact allowlist: permitted origins receive CORS preflight/responses but still
need the cookie. No authentication challenge is emitted, matching the Swift
client compatibility rule. JSON parsing uses the existing Swift-compatible
wire decoder (including first-value duplicate-key semantics).

## What a chain waits on

`waiting`, in `/health` and `/status`, says why the block after the tip could
not be fetched or executed when last tried: `body of <CID>: <reason>`. It is
absent while nothing has failed; `blockedOn` always says what the tip waits on.

`sync`, in `/status`, holds what the chain's last step left:

| Field | Meaning |
|---|---|
| `pendingHeaders` | Headers received and not yet weighed. |
| `headersAwaitingProof` | Child-chain headers waiting for a proof that weighs them. |
| `bodyWindow` | Blocks the node asks to execute next. |
| `bodiesRequested` | Bodies asked for that have not arrived. |
| `bodiesUnavailable` | Window blocks whose last fetch failed. |
| `bodiesParked` | Window blocks whose fetch failed at least once. |
| `awaitingParentFacts` | Blocks that need a block of the parent chain this node has not executed. |
| `jobsQueued` | The chain's jobs waiting for a worker. |
| `tipAdvancedAt` | When the tip last moved, in unix seconds, as this process saw it. |
| `secondsSinceTipAdvanced` | The time since then. |
| `blockedOn` | What the tip waits on: `atTip`, `headers`, `proofs`, `parent`, `bodies`, `bodiesUnavailable`, `execution` or `stalled`. |
| `headersSynced` | Whether a peer's whole log has been weighed since the node started. |
| `synced` | Whether the chain has caught up since the node started. |

A chain whose `bestHeaderHeight` is above its `height` and whose tip has not
moved for long is stuck, and `blockedOn` says on what: `parent` is a block of
the parent chain, `proofs` a proof of the block's own work. `stalled` means that
nothing is under way for the next block; it should not last. A node with no
peers never reports `synced`: it has no one to compare with.

Until `headersSynced`, a chain relays only the blocks this node mined, and its
child chains leave their peers' logs unread: such a child answers `parent`.
Until `synced`, transactions announced by peers are ignored. Transactions and
work submitted to this node's own API are taken at any time.

## Evidence and limits

`runtime_network` tests exercise real authenticated TCP/hello, a 200KB payload,
validated volume transfer and session fencing. `runtime_host` tests exercise
actual template construction, durable admission/execution, peer synchronization
and restart. `runtime_api` tests real HTTP authentication, origins, refusals,
size limits and cookie lifecycle. `runtime_cli` launches the binary, requests
and submits fixture work through HTTP, sends SIGTERM, and restarts from disk
without bootstrap volumes. These are local tests, not live network mining.

Template construction has differential coverage against the unchanged Swift
assembly. Node-generated absence/empty dictionary witnesses are checked by the
independent `lattice-light-client` verifier. The verifier separately has original
Swift differential coverage; byte-for-byte node proof generation parity is not
claimed.

`core::levels` provides proof-backed child imports, parent-before-child recovery,
parent continuity wakeups, parent-run rederivation and recursive unhosting.
Its bounded proof and pending-header schedulers authenticate real securing proofs,
repair missing retained proofs without crediting work twice, and fence index
responses by peer session. Recovery reloads all journaled genesis branch specs
from authenticated retained CAS. Focused tests include actual validation,
missing-parent parking, injected SQLite failure, proof repair and rehosting
without operator-supplied specs. Network hosting capability updates preserve root
sessions, and shutdown awaits Ivy transport teardown through an independent
signal. The actor now routes child stream/header/index/body work, runs actual proof jobs,
wakes children on executed parent facts, and assembles merged templates from
anchored executed snapshots. Scoped `/status`, `/accounts/:owner`, chain info,
genesis, transaction and block reads accept `?chainPath=Nexus/Alpha`. Child
transaction pools restore durable rows, preflight against executed child and
parent snapshots, gossip to hosting peers, and feed merged templates. An actual
signed child transfer was gossiped, mined and checked on both daemons after
restart; malformed signatures were rejected. Remote child-author build, push and commitment routes are implemented; see
[CHILD_AUTHOR_INTEGRATION.md](CHILD_AUTHOR_INTEGRATION.md) for the two-daemon
workflow and remaining derivation coverage. Local child work replies acknowledge only proofs
actually retained for the submitted root. See `docs/CHILD_NODE_INTEGRATION.md`
for the independent daemon harness evidence.
Public endpoint discovery and transient peer-backed volume retrieval are implemented;
see [READ_ENDPOINTS.md](READ_ENDPOINTS.md) and [PUBLIC_HTTP.md](PUBLIC_HTTP.md).
Canonical-height reads currently walk parent links; they do not yet use Swift's
optimized height index. No complete performance or API parity is claimed.
Existing lattice-formal bridges validate finite consensus/recovery traces;
they do not currently prove host scheduling, HTTP serving, or process lifecycle.

## Detached root body validation

Root `BodyEffect::Connect` now captures a sealed `RootConnectionTask` from the
live graph: root context, block, executed parent and inherited difficulty anchor.
The task does not clone the graph. It validates against an immutable WAL content
snapshot in the shared four-worker-cap execution/mining pool; pending execution
jobs take the next free slot before mining jobs. Already-running blocking jobs
are not preempted. Root/child preflight and merged template assembly share this
cap; synchronous scoped proof verification remains a separate executor.

Only actual validation can construct the completion. The actor rechecks current
root/parent/anchor facts and prepares accepted or excluded facts against the live
graph, inside the existing durable event flow. Unlike mining jobs, execution has
no tip-epoch fence: pinned Swift `BodyPipeline.swift` explicitly permits valid
side-fork execution after tip movement. Issued-worker ownership is independent
of body-fetch ownership, so a delayed failed fetch or cancellation cannot revoke
an authentic running verdict. Duplicate/excluded/changed-basis completions are
harmless or return to normal scheduling, never an unsolicited-result fail-stop.
An actual storage failure during admission still stops the actor and releases no
success response.

Fetched/mined root body scopes remain retained while waiting for worker capacity.
The worker and its completed result own these scopes, the WAL snapshot, and the
storage directory lease until live admission and the resulting synchronous drain
finish. Before completion, the worker restores reachable locally available
output and read dependencies from that snapshot and pins each restored Volume
under the sweep gate. Its disk-backed SQLite frontier avoids a Rust collection
of the entire reachable state and imposes no new state-size consensus cutoff.
Typed state traversal reconstructs exact independent Volume boundaries when
bytes exist only inside another complete Volume; existing manifests are
preserved unchanged. Wholly unavailable subtrees remain unavailable.

Actual root or child execution adopts the matching post-state lease before
committing facts. Speculative carried child state grants no execution authority.
Temporary leases survive descendant work and are then released; failure may
conservatively leave cache pins for startup cleanup. State adoption uses bounded
256-root pages, but its total synchronous work still scales with the available
output state; this is not full scheduling/performance parity. The worker's RAM
also includes its already-materialized validator output and its largest Volume.
No whole-store retention scan or arbitrary state-size rejection is introduced.
Unwanted queued scopes are released against the current body window. Snapshot
WAL growth and nonpreemptive policy execution retain the limits described in
`PORTING.md`.

Mining replies remain pending until execution/exclusion is durable. The Swift
`answerSideMined` exception is preserved: a held off-canonical header outside the
fork-child execution window receives `acceptedSide` without claiming execution;
an already-issued worker may still validate that side fork later.

Actual single-thread actor tests hold real worker completions while status and
reorg/fetch events proceed, execute a valid side fork after its fetch slot is
lost, verify the accepted-side reply before validation ends, saturate the shared
pool and sweep queued mined content without losing it, and inject a SQL failure
after header admission but before worker completion to check fail-stop/recovery.
Admission tests also prepare an invalid result before an unrelated sibling
arrives, then durably exclude it on the new graph and ignore a duplicate late
completion. Graph admission/preparation and persistence still run synchronously;
this is a validation scheduling boundary, not complete performance parity.
