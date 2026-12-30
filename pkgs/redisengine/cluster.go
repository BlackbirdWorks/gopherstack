package redisengine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/alicebob/miniredis/v2/server"
)

const (
	keyslotArgs    = 2
	nodeIDLen      = 40
	clusterSlots   = 16384
	clusterKeyslot = "KEYSLOT"
)

// SetClusterTopology makes CLUSTER SLOTS, SHARDS, NODES and KEYSLOT describe shards with the given node counts
// (primary plus replicas) split evenly over the 16384 slots. Every node reports this server's address; data is
// not partitioned. An empty list restores the single-node answers.
func (e *Engine) SetClusterTopology(name string, nodes []int) {
	if e == nil || e.Mini == nil || e.Mini.Server() == nil {
		return
	}

	if len(nodes) == 0 {
		e.topology = nil
	} else {
		e.topology = buildTopology(name, e.Host, e.Port, nodes)
	}

	e.installHook()
}

func (e *Engine) installHook() {
	g, t := e.guard, e.topology

	switch {
	case g == nil && t == nil:
		e.Mini.Server().SetPreHook(nil)
	default:
		e.Mini.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if g != nil && g.hook(p, cmd, args...) {
				return true
			}

			return t != nil && e.auth == "" && t.answer(p, cmd, args)
		})
	}
}

type topoNode struct {
	id      string
	primary string
}

type topoShard struct {
	nodes      []topoNode
	start, end int
}

type topology struct {
	host   string
	shards []topoShard
	port   int
}

func buildTopology(name, host string, port int, nodes []int) *topology {
	t := &topology{host: host, port: port}

	for i, n := range nodes {
		sh := topoShard{start: i * clusterSlots / len(nodes), end: (i+1)*clusterSlots/len(nodes) - 1}
		primary := nodeID(name, i, 0)

		for j := range max(n, 1) {
			tn := topoNode{id: nodeID(name, i, j)}
			if j > 0 {
				tn.primary = primary
			}

			sh.nodes = append(sh.nodes, tn)
		}

		t.shards = append(t.shards, sh)
	}

	return t
}

func nodeID(name string, shard, idx int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%d", name, shard, idx)))

	return hex.EncodeToString(sum[:])[:nodeIDLen]
}

func (t *topology) answer(p *server.Peer, cmd string, args []string) bool {
	if cmd != "CLUSTER" || len(args) == 0 {
		return false
	}

	switch strings.ToUpper(args[0]) {
	case "SLOTS":
		t.slots(p)
	case "SHARDS":
		t.shardsReply(p)
	case "NODES":
		p.WriteBulk(t.nodesText())
	case clusterKeyslot:
		if len(args) != keyslotArgs {
			return false
		}

		p.WriteInt(KeySlot(args[1]))
	default:
		return false
	}

	return true
}

func (t *topology) slots(p *server.Peer) {
	p.WriteLen(len(t.shards))

	for _, sh := range t.shards {
		p.WriteLen(2 + len(sh.nodes)) //nolint:mnd // start, end, then one entry per node
		p.WriteInt(sh.start)
		p.WriteInt(sh.end)

		for _, n := range sh.nodes {
			p.WriteLen(3) //nolint:mnd // ip, port, id
			p.WriteBulk(t.host)
			p.WriteInt(t.port)
			p.WriteBulk(n.id)
		}
	}
}

func (t *topology) shardsReply(p *server.Peer) {
	p.WriteLen(len(t.shards))

	for _, sh := range t.shards {
		p.WriteMapLen(2) //nolint:mnd // slots, nodes
		p.WriteBulk("slots")
		p.WriteLen(2) //nolint:mnd // one inclusive range
		p.WriteInt(sh.start)
		p.WriteInt(sh.end)
		p.WriteBulk("nodes")
		p.WriteLen(len(sh.nodes))

		for _, n := range sh.nodes {
			role := "master"
			if n.primary != "" {
				role = "replica"
			}

			p.WriteMapLen(6) //nolint:mnd // id, ip, port, role, replication-offset, health
			p.WriteBulk("id")
			p.WriteBulk(n.id)
			p.WriteBulk("ip")
			p.WriteBulk(t.host)
			p.WriteBulk("port")
			p.WriteInt(t.port)
			p.WriteBulk("role")
			p.WriteBulk(role)
			p.WriteBulk("replication-offset")
			p.WriteInt(0)
			p.WriteBulk("health")
			p.WriteBulk("online")
		}
	}
}

func (t *topology) nodesText() string {
	var b strings.Builder

	addr := t.host + ":" + strconv.Itoa(t.port) + "@" + strconv.Itoa(t.port)

	for i, sh := range t.shards {
		for j, n := range sh.nodes {
			flags, master, slots := "master", "-", " "+strconv.Itoa(sh.start)+"-"+strconv.Itoa(sh.end)
			if n.primary != "" {
				flags, master, slots = "slave", n.primary, ""
			}

			if i == 0 && j == 0 {
				flags = "myself," + flags
			}

			fmt.Fprintf(&b, "%s %s %s %s 0 0 %d connected%s\n", n.id, addr, flags, master, i+1, slots)
		}
	}

	return b.String()
}

// KeySlot is the cluster hash slot of key, honouring {hash tags}.
func KeySlot(key string) int {
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			key = key[i+1 : i+1+j]
		}
	}

	var crc uint16

	for i := range len(key) {
		crc ^= uint16(key[i]) << 8 //nolint:mnd // CRC16/XMODEM

		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021 //nolint:mnd // CRC16/XMODEM polynomial
			} else {
				crc <<= 1
			}
		}
	}

	return int(crc) % clusterSlots
}
