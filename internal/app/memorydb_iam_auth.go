package app

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/memorydb"
)

// wireMemoryDBIAMAuth lets embedded MemoryDB clusters verify IAM-auth tokens against IAM access keys and, under
// IAM enforcement, evaluate memorydb:Connect.
func wireMemoryDBIAMAuth(services []service.Registerable, enforceIAM bool) {
	var (
		mdbH *memorydb.Handler
		iamH *iambackend.Handler
	)

	for _, svc := range services {
		switch h := svc.(type) {
		case *memorydb.Handler:
			mdbH = h
		case *iambackend.Handler:
			iamH = h
		}
	}

	if mdbH == nil {
		return
	}

	bk, ok := mdbH.Backend.(*memorydb.InMemoryBackend)
	if !ok {
		return
	}

	bk.SetIAMAuth(func() memorydb.IAMAuthConfig {
		cfg := memorydb.IAMAuthConfig{Enforce: enforceIAM}

		if iamH != nil {
			if ids, idsOK := iamH.Backend.(memorydb.IAMIdentityProvider); idsOK {
				cfg.Identities = ids
			}
		}

		return cfg
	})
}
