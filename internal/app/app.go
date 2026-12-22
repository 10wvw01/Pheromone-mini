package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"strings"
	c "triggerEngine/pkg/contract"
)

type Trigger struct {
	Category string `json:"category"`
	Type     string `json:"type"`
}
type Object struct {
	Type  string  `json:"type"`
	Event Trigger `json:"event"`
}
type Rule struct {
	SO       string    `json:"so_name"`
	Func     string    `json:"func_name"`
	Triggers []Trigger `json:"trigger_events"`
}
type Function struct {
	Rule
	Resource c.Demand `json:"resource"`
}
type Message struct {
	Rule
	Attach *bool `json:"attach_objs"`
}
type App struct {
	Name      string     `json:"app_name"`
	Objects   []Object   `json:"objects"`
	Functions []Function `json:"functions"`
	Messages  []Message  `json:"messages"`
	SHA       string     `json:"-"`
}

func (r Rule) Matches(category, typ string) bool {
	for _, t := range r.Triggers {
		if t.Category == category && t.Type == typ {
			return true
		}
	}
	return false
}
func Safe(n string) bool {
	return filepath.Base(n) == n && strings.HasSuffix(n, ".so") && !strings.ContainsAny(n, "\\\x00")
}
func Valid(d c.Demand) bool {
	return d.Cores > 0 && d.Cores < 1e9 && d.MB > 0 && d.MB < 1<<43 && d.Need().CPU > 0
}
func Load(path string) (*App, error) {
	b, e := os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	// Reject duplicate keys, alternate casing and nulls that encoding/json
	// would otherwise silently merge into the same schema field.
	if err := checkKeys(json.NewDecoder(bytes.NewReader(b))); err != nil {
		return nil, err
	}
	var a App
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if e = d.Decode(&a); e != nil {
		return nil, e
	}
	bad := fmt.Errorf("INVALID_APP_CONFIG %s", path)
	if d.Decode(new(any)) != io.EOF || strings.TrimSpace(a.Name) == "" || len(a.Objects) == 0 || a.Functions == nil {
		return nil, bad
	}
	seen := map[string]bool{}
	for _, o := range a.Objects {
		if !token.IsIdentifier(o.Type) || seen[o.Type] || strings.TrimSpace(o.Event.Type) == "" || (o.Event.Category != "task" && o.Event.Category != "actor") {
			return nil, bad
		}
		seen[o.Type] = true
	}
	clear(seen)
	check := func(r Rule, cat string) bool {
		if !Safe(r.SO) || !token.IsIdentifier(r.Func) || !ast.IsExported(r.Func) || seen[r.Func] || len(r.Triggers) == 0 {
			return false
		}
		seen[r.Func] = true
		for _, t := range r.Triggers {
			if t.Category != cat || strings.TrimSpace(t.Type) == "" {
				return false
			}
		}
		return true
	}
	for _, f := range a.Functions {
		if !check(f.Rule, "task") || !Valid(f.Resource) {
			return nil, bad
		}
	}
	for _, m := range a.Messages {
		if !check(m.Rule, "actor") || m.Attach == nil {
			return nil, bad
		}
	}
	a.SHA = fmt.Sprintf("%x", sha256.Sum256(b))
	return &a, nil
}
func checkKeys(d *json.Decoder) error {
	tok, e := d.Token()
	if e != nil {
		return e
	}
	if tok == nil {
		return fmt.Errorf("null field")
	}
	if tok != json.Delim('{') && tok != json.Delim('[') {
		return nil
	}
	seen := map[string]bool{}
	for d.More() {
		if tok == json.Delim('{') {
			key, e := d.Token()
			if e != nil {
				return e
			}
			k, ok := key.(string)
			if !ok || k != strings.ToLower(k) || seen[k] {
				return fmt.Errorf("invalid or duplicate field %v", key)
			}
			seen[k] = true
		}
		if e = checkKeys(d); e != nil {
			return e
		}
	}
	_, e = d.Token()
	return e
}
