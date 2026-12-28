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
| `chains/Nexus/` | Its storage, with the operator API's `.cookie` and, while it runs, its URL in `.rpc-address` |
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

## Creating a child chain

`POST /chains` creates one, once, and answers `{"path", "created"}`:

```json
{"path": "Nexus/Beta", "spec": {"...": "a ChainSpec"},
 "premineTo": "<address, with a premine only>",
 "genesisTransactions": [{"transaction": {"...": "as POST /transactions takes"}}],
 "policyModules": ["<base64 of a WASM module the spec names>"]}
```

What fixes the genesis is checked and kept under `specs/`. The chain is not
hosted yet: list its path in a fragment's `hostedChains`, and its genesis is
mined. The same creation again answers `created: false`. A path created with
something else, or followed here without a spec, is 409.

## From another machine

`operatorListen` (`address:port`) opens the operator API to other machines and
`operatorTokens` names the file of its tokens. Both or neither; off by
default. With `--config` the keys are the same.

- **An address that cannot be listened on** is reported in the log and in
  `status.errors`, and the node runs without this listener until it is started
  again.
- **It is plain HTTP.** Put it on a private network or behind a proxy that
  adds TLS, never on a public address by itself.
- **Every request carries a token,** `/health` too: `Authorization: Bearer
  <token>`. The node's cookie is not one here, and a token is not one on the
  loopback API.
- **A token has a role or a list of routes.** `admin` may use every route,
  `read` every GET except `/tokens`. A list names each route as `METHOD
  /path`, with a parameter in braces (`GET /fetch/{cid}`) or one path of it
  (`PUT /config/fragments/market`). Only `admin` reaches `/tokens`. Anything
  else is 403.
- **No request names a file on the node's disk.** A change of `operatorTokens`
  is 400, and `POST /hosted-chains` 403.
- **Browsers** need their origin in `operatorAllowedOrigins`, and a token.

| Route | What it does |
|---|---|
| `GET /whoami` | The caller's own token: its name, and its role or routes |
| `GET /tokens` | Every token, without its secret |
| `POST /tokens` | Makes one: `{"name": "dash", "role": "read"}`, or `routes` in place of `role`. The answer's `token` is shown this once |
| `DELETE /tokens/{name}` | Revokes one, from the next request on |

The first token is made beside the node, with its cookie. The file holds each
token's SHA-256, only its owner may read it, and the Swift node reads the same
file. One edited by hand is read at the next start.

## What has no effect

What this node reads and does not act on is said at start:

- `stateWindow`, `stateWindows`: `state: recent` keeps the state of each
  chain's tip only, as `state: tip` did.
- `connectBatch`: each block is committed by itself.
- `webSocketURL`: none is advertised.

`externalAddress` must be an IP address here.

The Swift node's storage is not read. A root it has used is refused with its
storage left as it is: give this node a root of its own.

`lattice-node --config FILE` takes the settings of one file instead, whose
relative paths are relative to it. See [RUNTIME.md](RUNTIME.md).
