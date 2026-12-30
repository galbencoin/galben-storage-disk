//go:build testnet

// Experimental rules must not change the database format.

package disk

import (
	"bytes"
	"testing"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/protocol"
)

func TestRuntimeRulesKeepDatabaseFormat(t *testing.T) {
	net := must(protocol.NewTestNetwork(block.ChainID{1}, [64]byte{2}))
	net.Rules = block.DefaultRules()
	net.Rules.ASRWindow = 3
	net.Rules.MinimumBlockInterval = 2
	c := must(config.Load(map[string]string{"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4"}))
	// GLB5:2, testnet mode, 32-byte chain ID, 64-byte genesis hash,
	// then the two big-endian uint64 difficulty parameters.
	legacy := []byte("GLB5:2")
	legacy = append(legacy, 1)
	id, genesis := [32]byte{1}, [64]byte{2}
	legacy = append(legacy, id[:]...)
	legacy = append(legacy, genesis[:]...)
	legacy = append(legacy, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 1, 0x9a, 0xa0)
	for range 2 {
		s := must(Open(c, net))
		got := must(s.get([]byte("network")))
		check(t, s.Close())
		if !bytes.Equal(got, legacy) {
			t.Fatal("runtime rules changed the database network record")
		}
	}
}
