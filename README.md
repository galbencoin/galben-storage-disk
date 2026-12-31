# galben-storage-disk

Implements persistent disk-backed storage for the Galben blockchain.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/storage/disk`).

## Features

- Block, undo and active state persistence
- Transaction and address movement indexes
- Storage pruning, recovery and history protection
- Detection and repair of damaged block data

## Layout

`OpenWithLogger` uses the `mainnet` or `testnet` directory below the configured data directory.

| Path | Content |
| --- | --- |
| `database/` | Pebble database with headers, record references, active state and indexes |
| `blocks/` | Serialized blocks, managed by `galben-storage-blockfile` |
| `undo/` | Undo data, managed by `galben-storage-blockfile` |

Earlier versions also created `temporary/` and `pending/`. Nothing uses them, so they can be deleted if they are empty.

The database records the network mode, chain ID, genesis hash and difficulty parameters. Opening it with any other value returns `ErrNetwork`. Experimental block rules are not recorded, so the store cannot detect a change in them.

### Database keys

Integers are big-endian. The active state and height map exist in two generations, and `current` selects one of them.

| Key | Content |
| --- | --- |
| `network` | Format version (`GLB5:2`) and network parameters |
| `current` | Active generation, height, tip, work and monetary totals |
| `B` + block hash | Header, accumulated work, fees and references to the body and undo data |
| `H` or `I` + height | Active block hash, one prefix per generation |
| `D` or `E` + state key | Active state, one prefix per generation |
| `J` + block hash | Intent to activate a stored block |
| `L` + block hash | Local block waiting for activation, with its arrival order |
| `T` + transaction ID + block hash | Transaction index |
| `A` + address + height + offset + transaction ID + block hash | Address index |
| `T` | Checkpoint of an unfinished index build: its options and the last processed block |
| `indexes` | Options of the last complete index build |
| `movementRevision` | Counter that expires address history cursors |

## Durability

A block is synced to its file before the database references it. `Activate` switches the active tip in one atomic commit, for extensions and for reorganizations. If the process stops at any point, the next start recovers the last complete state and removes unreferenced data.

A long reorganization builds the other generation and then switches `current`. A later maintenance step removes the former generation.

Pebble ends the process with exit code 1 if it cannot write or sync its log, for example on a full volume. The next start recovers the last complete state. If a commit returns an error instead, the store returns `ErrUncertain` and rejects further operations. Close it and open it again.

## Indexes

The transaction and address indexes are optional and disabled by default. Changing either option rebuilds the indexes on the next start, using the block bodies that are still available. Queries on a disabled index return `ErrIndex`.

The rebuild writes many blocks in each batch, and syncs it together with a checkpoint every 16 MiB or 5 seconds. If it is interrupted, the next start with the same options continues from the checkpoint. Other options, or a reorganization that removes that block, start it again.

The rebuild respects `MinFreeDiskGiB`. If there is not enough space, `OpenWithLogger` returns `ErrSpace`. Free some space, or disable both indexes, which needs no reserve. If the error arrives before the rebuild starts, restoring the previous options also works.

`Transaction` verifies the identifier and the signature of the stored transaction, so it never returns altered data.

`MovementsPage` returns up to 256 entries per page for one address, oldest first. If the tip or the index changes between pages, it returns `ErrCursorExpired`, and the query must start again. `MovementsPageFrom` starts at a height, so that a wallet does not read its whole history after each block.

## Opening

`OpenWithProgress` accepts a context and an optional function that receives the stage, the units already processed and their total, which is zero while it is unknown. It is called at the start of each stage and at most twice per second. The stages are `opening_storage`, `restoring_state`, `rebuilding_indexes` and `recovering_blocks`.

Cancelling the context interrupts any of them. The next start continues or repeats the work from the last durable state. `OpenWithLogger` is the same operation without a context and without progress.

## Pruning

Block headers are never pruned. The active tip and genesis always keep their bodies.

- With `PruneGiB` set to 0, the store keeps the complete active history. The caller must use `ProtectHistory` while it stores a branch in several steps, because the store cannot know that the branch will become active.
- With a budget of at least 5 GiB, the store removes the oldest bodies and undo data when it exceeds the budget, until it reaches 90% of it.
- Bodies on alternative branches are removed once the branch leaves the active chain more than four blocks below the tip, even without a budget.
- `ProtectHistory` keeps the branch that a pending block needs. Protected data can delay pruning.
- The budget covers bodies and undo data after genesis. It does not include the database, waiting local blocks or segment space that is not yet compacted.

`MinFreeDiskGiB` reserves free space on the volume (2 GiB by default). Writes that would use the reserve fail with `ErrSpace` from `galben-storage-blockfile`. If pruning is enabled, the store then tries to free space.

`PruneStep` performs one bounded unit of work, and `Earliest` returns the first height of the continuous range of available bodies.

## Damaged data

Checksums detect altered bodies and undo data when they are read. The error matches `ErrDamaged` and names the block.

- **Bodies:** `Damaged` lists the affected blocks, and `Repair` replaces a body with a verified copy. `galben-ledger` requests that copy from other peers automatically. Until then the segment with the damaged body is not compacted, but pruning continues in the others. An index rebuild skips the block and finishes when it is repaired or pruned.
- **Undo data:** it cannot be downloaded. A reorganization rebuilds the state without it, and `DiscardUndo` or compaction removes the reference.
- **Other read errors:** they stop the operation and never remove data.

If the reference to the last record of a segment does not match the record header, `OpenWithLogger` keeps the whole segment instead of trimming it.

`OpenWithLogger` still fails if the database, the active heights or the state are inconsistent, or if a segment is missing or too short. That data has no local copy. Check the disk, keep the directory for diagnosis and synchronize again with an empty data directory.

## Flow

```text
OpenWithLogger
  -> check the network fingerprint
  -> read intents, block records and the active height map
  -> restore and audit the active state
  -> trim unpublished bytes, rebuild indexes if their options changed

store a block:  StageFrame -> append body and undo data -> sync
                -> one batch: record, intent and index rows
activate a tip: Activate -> one batch: state changes, height map and "current"
                (long forks build the other generation first)
prune:          PruneStep -> remove records -> compact segments -> delete files
```

The two commits are independent. A stored block with an intent survives a crash, and the ledger activates it after the next start.

## Ports and adapters

| Port | Direction | Adapter |
| --- | --- | --- |
| Pebble (`github.com/cockroachdb/pebble/v2`) | Outbound | Records, state and indexes in `database/` |
| `galben-storage-blockfile` | Outbound | Segments in `blocks/` and `undo/` |
| `state.Restore` functions | Implemented | `restore` in `activate.go` reads headers and state entries for it |
| Pebble logger | Implemented | `pebbleLogger` in `logging.go` forwards the severity to `log/slog` without the original text |
| `*slog.Logger` in `OpenWithLogger` | Outbound, optional | `[storage-disk]` messages about activations and pruning, and the progress of long operations every 10 seconds |

| Consumer | Uses |
| --- | --- |
| `galben-ledger` | Owner of the store. It also installs `ProtectHistory`, `SaveLocal` and `DropLocal` as hooks of `validation.Pending`. |
| `galben-p2p-service` | Decodes frames with `DecodeFrameWithRules` and recognizes the storage errors |
| `galben-node` | Recognizes the storage errors and passes `MovementCursor` through |

`galben-storage` defines the port for in-memory views. This module does not implement it.

## Example

```go
package disk_test

import (
	"errors"

	"galben.org/node/internal/config"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/disk"
)

// activeTip opens an existing store and reads the frame of its active tip.
func activeTip(cfg config.Config, net protocol.NetworkConfig) (raw []byte, err error) {
	store, err := disk.OpenWithLogger(cfg, net, nil)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	view, err := store.Restore()
	if err != nil {
		return nil, err // disk.ErrMissing for a new directory
	}
	return store.Block(view.Tip())
}
```

Only one process can open a data directory at a time.

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The Pebble version pinned in `go.mod`.

## Build

This is a library, so `go build` only checks that it compiles. Build it once for each profile:

```sh
go build ./...
go build -tags=testnet ./...
```

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
