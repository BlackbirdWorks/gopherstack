package dsql

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

const (
	engineKeyFile = "engine.key"
	engineKeySize = 32
	dirMode       = 0o700
	keyMode       = 0o600
)

// loadEngineKey returns the persisted key engine passwords derive from, creating it on first use.
func loadEngineKey(dir string) ([]byte, error) {
	if err := os.MkdirAll(dir, dirMode); err != nil {
		return nil, fmt.Errorf("dsql engine key: %w", err)
	}

	path := filepath.Join(dir, engineKeyFile)

	key, err := os.ReadFile(path)
	if err == nil && len(key) == engineKeySize {
		return key, nil
	}

	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("dsql engine key: %w", err)
	}

	key = make([]byte, engineKeySize)
	if _, err = rand.Read(key); err != nil {
		return nil, fmt.Errorf("dsql engine key: %w", err)
	}

	if err = os.WriteFile(path, key, keyMode); err != nil {
		return nil, fmt.Errorf("dsql engine key: %w", err)
	}

	return key, nil
}
