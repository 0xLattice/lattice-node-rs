# Configuration

`lattice-node --root PATH` takes every setting from `lattice.json` under
`PATH`, merged with the fragments in `config.d/`. The keys, their checks and
the merge rules are the Swift node's; its `docs/configuration.md` lists every
key. A configuration that does not check stops the node at start with the
reason and exit status 78, so that a process manager does not start it again.

Under the root:

| Path | What it is |
|---|---|
| `lattice.json`, `config.d/<name>.json` | The settings |
| `identity/Nexus.key` | The node's key, made at the first start |
| `chains/Nexus/` | Its storage, with the operator API's `.cookie` |
| `specs/` | The files of the child chains created here |

## Changing it while the node runs

The operator API reads and changes the settings of a node started with
`--root`, as the Swift node's does. On any other node these routes answer 409.

| Route | What it does |
|---|---|
| `GET /config` | The merged settings (`spec`), the files they came from, and how the node compares (`status`) |
| `GET /config/fragments/{name}` | One file as it is, its version in `ETag`. `lattice` is `lattice.json` |
| `PUT /config/fragments/{name}` | Replaces a fragment. `lattice.json` is never written |
| `DELETE /config/fragments/{name}` | Removes a fragment |

- **What applies when.** The hosted chains and their peers apply at once.
  Every other key waits for the next start, listed in `status.pendingRestart`.
- **Refused changes.** One the node would not start from is 400, and nothing
  is written.
- **Two editors.** Send `If-Match` with the version that was read, or
  `If-None-Match: *` where there was none. When another change came first the
  answer is 412: read it again.
- **Edited by hand.** The files are read again on `SIGHUP` (not on Windows).
  What does not check is not used, and is reported in `status.errors`.
- **A chain that does not start** is reported in `status.chains` with the
  reason. The node and its other chains run on, also after a restart.

`POST /hosted-chains` answers 409 here: the files say what is hosted.

## What has no effect

What this node reads and does not act on is said at start:

- `stateWindow`, `stateWindows`: `state: recent` keeps the state of each
  chain's tip only, as `state: tip` did.
- `connectBatch`: each block is committed by itself.
- `webSocketURL`: none is advertised.
- `operatorListen`, `operatorTokens`, `operatorAllowedOrigins`: there is no
  remote operator listener.

`externalAddress` must be an IP address here.

The Swift node's storage is not read. A root it has used is refused with its
storage left as it is: give this node a root of its own.

`lattice-node --config FILE` takes the settings of one file instead, whose
relative paths are relative to it. See [RUNTIME.md](RUNTIME.md).
