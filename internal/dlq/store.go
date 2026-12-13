// Package dlq persists failed webhook deliveries atomically as JSON files for safe inspection and replay.
package dlq

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// DeadLetter represents one permanently failed webhook delivery preserved for replay.
type DeadLetter struct {
	ID         string            `json:"id"`
	Flow       string            `json:"flow"`
	Headers    map[string]string `json:"headers,omitempty"`
	Payload    json.RawMessage   `json:"payload"`
	Error      string            `json:"error"`
	Attempts   int               `json:"attempts"`
	FailedAt   string            `json:"failedAt"`
}

// Store manages atomic JSON Dead-Letter Queue files on disk.
type Store struct {
	mu  sync.Mutex
	dir string
}

// NewStore initializes a Dead-Letter Queue directory.
func NewStore(dir string) (*Store, error) {
	if dir == "" {
		dir = "./dlq_data"
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

// Save writes one failed webhook envelope atomically to disk.
func (s *Store) Save(item DeadLetter) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item.ID == "" {
		item.ID = fmt.Sprintf("dlq-%d", time.Now().UnixNano())
	}
	if item.FailedAt == "" {
		item.FailedAt = time.Now().UTC().Format(time.RFC3339)
	}
	raw, err := json.MarshalIndent(item, "", "  ")
	if err != nil {
		return err
	}
	dst := filepath.Join(s.dir, item.ID+".json")
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

// List returns up to limit newest DeadLetter records on disk.
func (s *Store) List(limit int) ([]DeadLetter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() > entries[j].Name()
	})
	var out []DeadLetter
	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".json" {
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(s.dir, ent.Name()))
		if readErr != nil {
			continue
		}
		var item DeadLetter
		if json.Unmarshal(raw, &item) == nil {
			out = append(out, item)
		}
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// Delete removes a replayed DeadLetter entry by ID.
func (s *Store) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return os.Remove(filepath.Join(s.dir, id+".json"))
}
