# galben-storage-disk

Implements persistent disk-backed storage for the Galben blockchain.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/storage/disk`).

## Features

- Block, undo and active state persistence
- Transaction and address movement indexes
- Storage pruning, recovery and history protection

## Layout

`Open` uses the `mainnet` or `testnet` directory below the configured data directory.

| Path | Content |
| --- | --- |
| `database/` | Pebble database with headers, record references, active state and indexes |
| `blocks/` | Serialized blocks, managed by `galben-storage-blockfile` |
| `undo/` | Undo data, managed by `galben-storage-blockfile` |
| `temporary/`, `pending/` | Created when the store opens. The current version does not write to them. |

The database records the network mode, chain ID, genesis hash and difficulty parameters. Opening it with any other value returns `ErrNetwork`. Experimental block rules are not recorded, so the store cannot detect a change in them.

## Durability

A block is synced to its file before the database references it. `Activate` switches the active tip in one atomic commit, for extensions and for reorganizations. If the process stops at any point, the next `Open` recovers the last complete state and removes unreferenced data.

If the database cannot confirm a write, the store returns `ErrUncertain` and rejects further operations. Close it and open it again.

## Indexes

The transaction and address indexes are optional and disabled by default. Changing either option rebuilds the indexes on the next `Open`, using the block bodies that are still available. Queries on a disabled index return `ErrIndex`.

`MovementsPage` and `LatestMovementsPage` return up to 256 entries per page for one address. If the tip or the index changes between pages, they return `ErrCursorExpired`, and the query must start again.

## Pruning

Block headers are never pruned. The active tip and genesis always keep their bodies.

- With `PruneGiB` set to 0, the store keeps the complete active history.
- With a budget of at least 5 GiB, the store removes the oldest bodies and undo data when it exceeds the budget, until it reaches 90% of it.
- Bodies on alternative branches are removed once the branch leaves the active chain more than four blocks below the tip, even without a budget.
- `ProtectHistory` keeps the branch that a pending block needs. Protected data can delay pruning.

`MinFreeDiskGiB` reserves free space on the volume (2 GiB by default). Writes that would use the reserve fail with `ErrSpace` from `galben-storage-blockfile`. If pruning is enabled, the store then tries to free space.

`PruneStep` performs one bounded unit of work, and `Earliest` returns the first height of the continuous range of available bodies.

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The Pebble version pinned in `go.mod`.

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
