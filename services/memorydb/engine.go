package memorydb

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc"
	"github.com/blackbirdworks/gopherstack/pkgs/redisengine"
)

// Engine mode constants. Only embedded starts a server; stub and docker keep
// synthetic endpoints, matching ElastiCache where docker is a pass-through.
const (
	EngineEmbedded = "embedded"
	EngineDocker   = "docker"
	EngineStub     = "stub"
)

const engineLabel = "memorydb"

// SetEngine selects the data-plane mode and the optional port allocator. It
// does not affect clusters that already exist.
func (b *InMemoryBackend) SetEngine(mode string, alloc *portalloc.Allocator) {
	b.mu.Lock("SetEngine")
	defer b.mu.Unlock()

	b.engineMode = mode
	b.allocator = alloc
}

// startEngineLocked starts the cluster's Redis server when embedded mode is on. Must hold b.mu.
func (b *InMemoryBackend) startEngineLocked(c *Cluster) error {
	if b.engineMode != EngineEmbedded || c.engine != nil {
		return nil
	}

	eng, err := b.startRedis(c)
	if err != nil {
		return fmt.Errorf("start data plane for cluster %q: %w", c.Name, err)
	}

	c.engine = eng
	b.syncAuthLocked(c)

	return nil
}

// stopEngine closes the cluster's server and releases its port.
func (b *InMemoryBackend) stopEngine(c *Cluster) {
	c.engine.Close()
	c.engine = nil
	c.authUsers = nil
	b.releaseDockLocked(c)
}

// startAllEnginesLocked (re)starts servers for every cluster, used after Restore. Must hold b.mu.
func (b *InMemoryBackend) startAllEnginesLocked() {
	for _, t := range b.clusters {
		for _, c := range t.All() {
			if b.docker != nil {
				b.relaunchDockerLocked(c)

				continue
			}

			_ = b.startEngineLocked(c)
		}
	}
}

// stopAllEnginesLocked closes every cluster's server. Must hold b.mu.
func (b *InMemoryBackend) stopAllEnginesLocked() {
	for _, t := range b.clusters {
		for _, c := range t.All() {
			b.stopEngine(c)
		}
	}
}

// syncAllAuthLocked re-applies ACL passwords to every running server. Must hold b.mu.
func (b *InMemoryBackend) syncAllAuthLocked() {
	for _, t := range b.clusters {
		for _, c := range t.All() {
			b.syncAuthLocked(c)
		}
	}
}

// syncAuthLocked mirrors the cluster ACL's password users into the server's AUTH
// table. Only the first password per user is enforced; access strings are enforced by the engine. Must hold b.mu.
func (b *InMemoryBackend) syncAuthLocked(c *Cluster) {
	b.syncDockerACLLocked(c)

	if c.engine == nil || c.engine.Mini == nil {
		return
	}

	defer c.engine.SetClusterTopology(c.Name, shardNodeCounts(c))

	for _, name := range c.authUsers {
		c.engine.Mini.RequireUserAuth(name, "")
	}

	c.authUsers = nil
	_ = c.engine.SetUserAccess(nil)

	region := c.Region
	if region == "" {
		region = b.defaultRegion
	}

	acl, ok := b.aclsStore(region).Get(c.ACLName)
	if !ok {
		return
	}

	var access []redisengine.UserAccess

	for _, userName := range acl.UserNames {
		u, found := b.usersStore(region).Get(userName)
		if found && u.AuthType == authTypeIAM {
			iam := redisengine.UserAccess{
				Name: u.Name, AccessString: enforceableAccess(c, u), VerifyToken: b.iamVerifier(c, u, region),
			}
			c.authUsers = append(c.authUsers, u.Name)
			access = append(access, iam)

			continue
		}

		if !found || len(u.Passwords) == 0 {
			continue
		}

		c.engine.Mini.RequireUserAuth(u.Name, u.Passwords[0])
		c.authUsers = append(c.authUsers, u.Name)
		access = append(
			access,
			redisengine.UserAccess{Name: u.Name, Password: u.Passwords[0], AccessString: enforceableAccess(c, u)},
		)
	}

	if err := c.engine.SetUserAccess(access); err != nil {
		logger.Load(context.Background()).Warn("memorydb: access string not enforced", "cluster", c.Name, "error", err)
	}
}

func shardNodeCounts(c *Cluster) []int {
	counts := make([]int, max(int(c.NumShards), 1))
	for i := range counts {
		counts[i] = 1 + int(c.NumReplicasPerShard)
	}

	return counts
}

func (b *InMemoryBackend) iamVerifier(c *Cluster, u *User, region string) func(string) bool {
	now := b.now
	t := iamTarget{clusterARN: c.ARN, userARN: u.ARN, cluster: c.Name, user: u.Name, region: region}

	return func(token string) bool {
		return iamTokenValid(token, t.cluster, t.user, region, now()) &&
			iamPrincipalAllowed(b.iamAuthConfig(), token, t)
	}
}

// enforceableAccess returns the user's access string, or "off" when the engine cannot enforce it so the user is
// locked out rather than silently unrestricted.
func enforceableAccess(c *Cluster, u *User) string {
	err := redisengine.ValidateAccessString(u.AccessString)
	if err == nil {
		return u.AccessString
	}

	logger.Load(context.Background()).Warn("memorydb: access string not enforceable; user disabled",
		"cluster", c.Name, "user", u.Name, "error", err)

	return "off"
}

// dataEndpoint returns the real server address for the cluster, or nil when none is running.
func (c *Cluster) dataEndpoint() *endpointObject {
	if len(c.endpoints) > 0 && len(c.endpoints[0]) > 0 {
		ep := c.endpoints[0][0]

		return &endpointObject{Address: ep.Host, Port: int32(ep.Port)} //nolint:gosec // TCP port fits int32
	}

	if c.engine == nil || c.engine.Mini == nil {
		return nil
	}

	return &endpointObject{Address: c.engine.Host, Port: int32(c.engine.Port)} //nolint:gosec // TCP port fits int32
}
