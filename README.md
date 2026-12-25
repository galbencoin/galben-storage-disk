# galben-storage-disk

Implements persistent disk-backed storage for the Galben blockchain.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/storage/disk`).

## Features

- Block, undo and active state persistence
- Transaction and address movement indexes
- Storage pruning, recovery and history protection

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
