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

What this node reads and does not act on is said at start:

- `stateWindow`, `stateWindows`: `state: recent` keeps the state of each
  chain's tip only, as `state: tip` did.
- `connectBatch`: each block is committed by itself.
- `webSocketURL`: none is advertised.
- `operatorListen`, `operatorTokens`, `operatorAllowedOrigins`: there is no
  remote operator listener.

Settings are read at start only: a `SIGHUP` changes nothing yet.

`externalAddress` must be an IP address here.

The Swift node's storage is not read. A root it has used is refused with its
storage left as it is: give this node a root of its own.

`lattice-node --config FILE` takes the settings of one file instead, whose
relative paths are relative to it. See [RUNTIME.md](RUNTIME.md).
