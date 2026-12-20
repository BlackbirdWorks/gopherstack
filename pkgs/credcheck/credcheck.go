// Package credcheck holds the accepted-access-key list behind the opt-in
// credential checking of the emulator, plus the runtime control route.
package credcheck

import (
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/lockmetrics"
)

// Resolver looks up credentials that live outside the configured list (IAM
// access keys, STS sessions). It returns the secret ("" when unknown) and
// whether the key is valid.
type Resolver func(accessKeyID, sessionToken string) (secret string, ok bool)

// Store is the thread-safe accepted-key list. A secret of "" accepts the key
// without verifying signatures made with it.
type Store struct {
	keys     map[string]string
	initial  map[string]string
	mu       *lockmetrics.RWMutex
	resolver Resolver
	enabled  bool
}

// New returns a Store that checks credentials when enabled is true, seeded with
// keys (access key ID to optional secret). Reset restores that seed.
func New(enabled bool, keys map[string]string) *Store {
	s := &Store{
		enabled: enabled,
		initial: cloneKeys(keys),
		keys:    cloneKeys(keys),
		mu:      lockmetrics.New("credcheck"),
	}

	return s
}

// Enabled reports whether credential checking is on.
func (s *Store) Enabled() bool { return s != nil && s.enabled }

// SetResolver installs the fallback lookup for IAM/STS credentials.
func (s *Store) SetResolver(r Resolver) {
	s.mu.Lock("SetResolver")
	defer s.mu.Unlock()

	s.resolver = r
}

// Lookup returns the secret registered for accessKeyID and whether the key is
// accepted, consulting the configured list first and then the resolver.
func (s *Store) Lookup(accessKeyID, sessionToken string) (string, bool) {
	s.mu.RLock("Lookup")
	secret, ok := s.keys[accessKeyID]
	resolver := s.resolver
	s.mu.RUnlock()

	if ok {
		return secret, true
	}

	if resolver != nil {
		return resolver(accessKeyID, sessionToken)
	}

	return "", false
}

// Put adds or replaces one accepted key.
func (s *Store) Put(accessKeyID, secret string) {
	s.mu.Lock("Put")
	defer s.mu.Unlock()

	s.keys[accessKeyID] = secret
}

// Delete removes one accepted key and reports whether it existed.
func (s *Store) Delete(accessKeyID string) bool {
	s.mu.Lock("Delete")
	defer s.mu.Unlock()

	_, ok := s.keys[accessKeyID]
	delete(s.keys, accessKeyID)

	return ok
}

// Replace swaps the whole list.
func (s *Store) Replace(keys map[string]string) {
	s.mu.Lock("Replace")
	defer s.mu.Unlock()

	s.keys = cloneKeys(keys)
}

// Reset restores the list the Store was created with.
func (s *Store) Reset() {
	s.mu.Lock("Reset")
	defer s.mu.Unlock()

	s.keys = cloneKeys(s.initial)
}

// Entry describes one accepted key without revealing its secret.
type Entry struct {
	AccessKeyID string `json:"accessKeyId"`
	HasSecret   bool   `json:"hasSecret"`
}

// Entries lists the configured keys sorted by ID.
func (s *Store) Entries() []Entry {
	s.mu.RLock("Entries")
	defer s.mu.RUnlock()

	out := make([]Entry, 0, len(s.keys))
	for id, secret := range s.keys {
		out = append(out, Entry{AccessKeyID: id, HasSecret: secret != ""})
	}

	slices.SortFunc(out, func(a, b Entry) int { return strings.Compare(a.AccessKeyID, b.AccessKeyID) })

	return out
}

// ParseKeys parses "AKID[:SECRET],AKID2[:SECRET2]" entries.
func ParseKeys(entries []string) map[string]string {
	keys := make(map[string]string, len(entries))

	for _, e := range entries {
		for part := range strings.SplitSeq(e, ",") {
			id, secret, _ := strings.Cut(strings.TrimSpace(part), ":")
			if id != "" {
				keys[id] = secret
			}
		}
	}

	return keys
}

func cloneKeys(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	maps.Copy(out, in)

	return out
}
