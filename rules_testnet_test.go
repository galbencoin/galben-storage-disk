//go:build testnet

package disk

import (
	"bytes"
	"encoding/binary"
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
	var legacy bytes.Buffer
	legacy.WriteString("GLB5:2")
	check(t, binary.Write(&legacy, binary.BigEndian, struct {
		Mode      protocol.NetworkMode
		ChainID   [32]byte
		Genesis   [64]byte
		Consensus protocol.Consensus
	}{net.Mode, net.ChainID, net.GenesisBlockHash, net.Consensus}))
	for range 2 {
		s := must(Open(c, net))
		got := must(s.get([]byte("network")))
		check(t, s.Close())
		if !bytes.Equal(got, legacy.Bytes()) {
			t.Fatal("runtime rules changed the database network record")
		}
	}
}
