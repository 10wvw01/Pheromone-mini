package mockdatasdk

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const scheme = "mock://batch/"

type Store struct {
	directory string
}

func Open(directory string) (*Store, error) {
	if directory == "" {
		return nil, fmt.Errorf("mock Data SDK directory is required")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	return &Store{directory: directory}, nil
}

func (s *Store) Commit(values []int64) (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	key := hex.EncodeToString(id[:])
	file := filepath.Join(s.directory, key)
	data, err := json.Marshal(values)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		return "", err
	}
	return scheme + key, nil
}

func (s *Store) Read(token string) ([]int64, error) {
	key, ok := strings.CutPrefix(token, scheme)
	decoded, err := hex.DecodeString(key)
	if !ok || err != nil || len(decoded) != 16 {
		return nil, fmt.Errorf("invalid mock Data SDK token")
	}
	data, err := os.ReadFile(filepath.Join(s.directory, key))
	if err != nil {
		return nil, err
	}
	var values []int64
	if err := json.Unmarshal(data, &values); err != nil {
		return nil, err
	}
	return values, nil
}
