package glue

import (
	"fmt"
	"maps"
	"sort"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/strs"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/awstime"
)

func cloneUDF(u *UserDefinedFunction) *UserDefinedFunction {
	cp := *u
	cp.ResourceURIs = make([]ResourceURI, len(u.ResourceURIs))
	copy(cp.ResourceURIs, u.ResourceURIs)
	cp.Tags = maps.Clone(u.Tags)

	return &cp
}

func (b *InMemoryBackend) udfKey(dbName, name string) string {
	return strs.Fold(dbName) + "|" + name
}

func (b *InMemoryBackend) udfARN(dbName, name string) string {
	return arn.Build("glue", b.region, b.accountID, "userDefinedFunction/"+dbName+"/"+name)
}

// countUDFsInDatabase returns the number of user-defined functions currently
// stored under dbName. Must be called with b.mu held (read or write).
func (b *InMemoryBackend) countUDFsInDatabase(dbName string) int {
	n := 0
	b.udfs.Range(func(u *UserDefinedFunction) bool {
		if strs.Equal(u.DatabaseName, dbName) {
			n++
		}

		return true
	})

	return n
}

func (b *InMemoryBackend) CreateUserDefinedFunction(
	dbName string,
	input UserDefinedFunction,
	tags map[string]string,
) (*UserDefinedFunction, error) {
	dbName = strs.Fold(dbName)
	b.mu.Lock("CreateUserDefinedFunction")
	defer b.mu.Unlock()

	if !b.databases.Has(dbName) {
		return nil, fmt.Errorf("database %q not found: %w", dbName, ErrNotFound)
	}
	key := b.udfKey(dbName, input.FunctionName)
	if b.udfs.Has(key) {
		return nil, fmt.Errorf(
			"user defined function %q already exists in database %q: %w",
			input.FunctionName,
			dbName,
			ErrAlreadyExists,
		)
	}

	if b.countUDFsInDatabase(dbName) >= b.limits.functionsPerDatabase {
		return nil, fmt.Errorf(
			"%w: database %q is already at the %d function limit",
			ErrResourceNumberLimitExceeded, dbName, b.limits.functionsPerDatabase,
		)
	}

	udf := input
	udf.DatabaseName = dbName
	udf.CatalogID = b.resolveCatalogID(input.CatalogID)
	udf.FunctionARN = b.udfARN(dbName, input.FunctionName)
	udf.CreateTime = float64(time.Now().Unix())
	udf.ResourceURIs = stampResourceURIs(input.ResourceURIs, nil)
	b.udfs.Put(&udf)
	if len(tags) > 0 {
		_ = b.tagResource(udf.FunctionARN, tags)
	}

	return cloneUDF(&udf), nil
}

func (b *InMemoryBackend) GetUserDefinedFunction(
	dbName, name string,
) (*UserDefinedFunction, error) {
	dbName = strs.Fold(dbName)
	b.mu.RLock("GetUserDefinedFunction")
	defer b.mu.RUnlock()

	u, ok := b.udfs.Get(b.udfKey(dbName, name))
	if !ok {
		return nil, fmt.Errorf(
			"user defined function %q not found in database %q: %w",
			name,
			dbName,
			ErrNotFound,
		)
	}

	return cloneUDF(u), nil
}

func (b *InMemoryBackend) GetUserDefinedFunctions(dbName string) []*UserDefinedFunction {
	dbName = strs.Fold(dbName)
	b.mu.RLock("GetUserDefinedFunctions")
	defer b.mu.RUnlock()

	var out []*UserDefinedFunction
	for _, u := range b.udfs.All() {
		if dbName == "" || u.DatabaseName == dbName {
			out = append(out, cloneUDF(u))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FunctionName < out[j].FunctionName })

	return out
}

func (b *InMemoryBackend) UpdateUserDefinedFunction(
	dbName, name string,
	input UserDefinedFunction,
) error {
	dbName = strs.Fold(dbName)
	b.mu.Lock("UpdateUserDefinedFunction")
	defer b.mu.Unlock()

	key := b.udfKey(dbName, name)
	existing, ok := b.udfs.Get(key)
	if !ok {
		return fmt.Errorf(
			"user defined function %q not found in database %q: %w",
			name,
			dbName,
			ErrNotFound,
		)
	}
	input.DatabaseName = dbName
	input.FunctionName = name
	input.FunctionARN = existing.FunctionARN
	input.CatalogID = existing.CatalogID
	input.CreateTime = existing.CreateTime
	input.ResourceURIs = stampResourceURIs(input.ResourceURIs, existing.ResourceURIs)
	input.Tags = existing.Tags
	b.udfs.Put(&input)

	return nil
}

func (b *InMemoryBackend) DeleteUserDefinedFunction(dbName, name string) error {
	dbName = strs.Fold(dbName)
	b.mu.Lock("DeleteUserDefinedFunction")
	defer b.mu.Unlock()

	key := b.udfKey(dbName, name)
	if !b.udfs.Has(key) {
		return fmt.Errorf(
			"user defined function %q not found in database %q: %w",
			name,
			dbName,
			ErrNotFound,
		)
	}
	b.udfs.Delete(key)

	return nil
}

// stampResourceURIs keeps LastModified for unchanged URIs and stamps new or changed ones with now.
func stampResourceURIs(uris, previous []ResourceURI) []ResourceURI {
	if len(uris) == 0 {
		return uris
	}

	now := awstime.NewEpochTime(time.Now().UTC())
	out := make([]ResourceURI, len(uris))

	for i, u := range uris {
		u.LastModified = &now

		for _, p := range previous {
			if p.ResourceType == u.ResourceType && p.URI == u.URI && p.LastModified != nil {
				u.LastModified = p.LastModified

				break
			}
		}

		out[i] = u
	}

	return out
}
