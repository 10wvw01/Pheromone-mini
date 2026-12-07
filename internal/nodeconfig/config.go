// Package nodeconfig defines the single-node deployment topology.
package nodeconfig

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
)

var namePattern = regexp.MustCompile("^[a-zA-Z0-9_-]{1,48}$")

type Config struct {
	Namespace       string   `json:"namespace"`
	RunDir          string   `json:"run_dir"`
	Processes       []string `json:"processes"`
	QueueCapacity   uint32   `json:"queue_capacity"`
	QueueMaxBytes   uint32   `json:"queue_max_bytes"`
	JournalCapacity uint32   `json:"journal_capacity"`
	HeartbeatMS     int      `json:"heartbeat_ms"`
	HeartbeatTTLMS  int      `json:"heartbeat_ttl_ms"`
	LoadTTLMS       int      `json:"load_ttl_ms"`
}

func Load(path string) (Config, error) {
	var c Config
	f, err := os.Open(path)
	if err != nil {
		return c, err
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 1<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return c, errors.New("configuration must contain one JSON object")
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if !namePattern.MatchString(c.Namespace) || !filepath.IsAbs(c.RunDir) {
		return errors.New("namespace must be a safe identifier and run_dir an absolute path")
	}
	if len(c.Processes) == 0 || len(c.Processes) > 64 {
		return errors.New("processes must contain 1–64 IDs")
	}
	seen := make(map[string]bool)
	for _, p := range c.Processes {
		if !namePattern.MatchString(p) || seen[p] {
			return fmt.Errorf("invalid or duplicate process ID %q", p)
		}
		seen[p] = true
	}
	if c.QueueCapacity == 0 || c.QueueCapacity > 65536 || c.QueueMaxBytes == 0 || c.QueueMaxBytes > 65536 || c.JournalCapacity == 0 || c.JournalCapacity > 65535 {
		return errors.New("invalid queue or journal capacity")
	}
	if c.HeartbeatMS <= 0 || c.HeartbeatTTLMS <= c.HeartbeatMS || c.LoadTTLMS <= 0 {
		return errors.New("invalid heartbeat or load timing")
	}
	if len(c.QueueSocket()) >= 108 || len(c.NodeSocket()) >= 108 {
		return errors.New("Unix socket path too long")
	}
	return nil
}

func (c Config) QueueSocket() string { return filepath.Join(c.RunDir, c.Namespace+"-queue.sock") }
func (c Config) NodeSocket() string  { return filepath.Join(c.RunDir, c.Namespace+"-node.sock") }
func (c Config) InputName() string   { return "/" + c.Namespace + "_input" }
func (c Config) JournalName() string {
	return "/" + c.Namespace + "_journal"
}
func (c Config) OutputName(process string) string {
	return "/" + c.Namespace + "_out_" + process
}
