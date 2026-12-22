package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/token"
	"io"
	"math"
	"reflect"
	"regexp"
	"sync"
	"triggerEngine/internal/node/artifact"
	"triggerEngine/internal/node/trigger"
	c "triggerEngine/pkg/contract"
)

const bucket = "apps"

type Store interface {
	List(context.Context, string) ([]string, error)
	Get(context.Context, string, string) ([]byte, error)
	Put(context.Context, string, string, []byte) error
}
type Artifacts interface {
	Get(context.Context, string, string) (c.Artifact, error)
}
type Entry struct {
	AppName   string `json:"app_name"`
	State     string `json:"state"`
	Functions int    `json:"function_count"`
	Triggers  int    `json:"trigger_count"`
}
type registration struct {
	App       c.AppDefinition       `json:"app"`
	Artifacts map[string]c.Artifact `json:"artifacts"`
}
type Registry struct {
	mu    sync.Mutex
	apps  map[string]registration
	store Store
	art   Artifacts
	index *trigger.Index
}

func New(s Store, a Artifacts, i *trigger.Index) *Registry {
	return &Registry{store: s, art: a, index: i, apps: map[string]registration{}}
}
func entry(a c.AppDefinition) Entry {
	return Entry{a.AppName, "ACTIVE", len(a.Functions), len(a.Triggers)}
}
func (r *Registry) List() map[string]Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := map[string]Entry{}
	for k, v := range r.apps {
		m[k] = entry(v.App)
	}
	return m
}

var name = regexp.MustCompile("^[A-Za-z_][A-Za-z_0-9-]{0,126}$")
var invalid = errors.New("INVALID_CONFIG")
var storage = errors.New("STORAGE_ERROR")

func decode(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return invalid
	}
	return nil
}
func Parse(b []byte) (a c.AppDefinition, e error) { e = decode(b, &a); return }
func build(apps map[string]registration) (*trigger.Snapshot, error) {
	s := &trigger.Snapshot{ByName: map[string]map[string][]trigger.Rule{}, Immediate: map[string][]trigger.Rule{}}
	owners := map[string]string{}
	for id, reg := range apps {
		a := reg.App
		if !name.MatchString(id) || len(a.Functions) == 0 || len(a.Triggers) == 0 {
			return nil, invalid
		}
		defs := map[string]trigger.Rule{}
		for _, f := range a.Functions {
			d := f.Resource
			if !artifact.Valid(id, f.SO) || !token.IsIdentifier(f.Func) || !token.IsExported(f.Func) || defs[f.Func].App != "" || d.Cores < .001 || d.Cores > 100000 || math.Abs(d.Cores*1000-math.Round(d.Cores*1000)) > 1e-8 || d.MB <= 0 || d.MB > 1<<40 {
				return nil, invalid
			}
			defs[f.Func] = trigger.Rule{App: id, Def: f, Artifact: reg.Artifacts[f.SO]}
		}
		names := map[string]bool{}
		for _, t := range a.Triggers {
			b, p := t.Bucket, t.Primitive
			if !name.MatchString(t.Name) || names[t.Name] || b == "" || len(p.Functions) == 0 {
				return nil, invalid
			}
			names[t.Name] = true
			if owners[b] != "" && owners[b] != id {
				return nil, errors.New("BUCKET_CONFLICT")
			}
			owners[b] = id
			seen := map[string]bool{}
			var targets []trigger.Rule
			for _, n := range p.Functions {
				f, ok := defs[n]
				if !ok || seen[n] {
					return nil, invalid
				}
				seen[n] = true
				targets = append(targets, f)
			}
			switch t.Type {
			case "BY_NAME":
				var key string
				if json.Unmarshal(p.Key, &key) != nil || key == "" || s.ByName[b][key] != nil {
					return nil, invalid
				}
				if s.ByName[b] == nil {
					s.ByName[b] = map[string][]trigger.Rule{}
				}
				s.ByName[b][key] = targets
			case "IMMEDIATE":
				if p.Key != nil || s.Immediate[b] != nil {
					return nil, invalid
				}
				s.Immediate[b] = targets
			default:
				return nil, invalid
			}
		}
	}
	return s, nil
}
func (r *Registry) resolve(ctx context.Context, a c.AppDefinition) (registration, error) {
	x := registration{a, map[string]c.Artifact{}}
	if _, e := build(map[string]registration{a.AppName: x}); e != nil {
		return x, e
	}
	for _, f := range a.Functions {
		if _, ok := x.Artifacts[f.SO]; ok {
			continue
		}
		v, e := r.art.Get(ctx, a.AppName, f.SO)
		if e != nil {
			return x, e
		}
		if v.Platform != c.Local() {
			return x, invalid
		}
		x.Artifacts[f.SO] = v
	}
	return x, nil
}
func (r *Registry) Register(ctx context.Context, a c.AppDefinition) (Entry, error) {
	raw, e := json.Marshal(a)
	if e != nil {
		return Entry{}, invalid
	}
	app, e := Parse(raw)
	if e != nil {
		return Entry{}, e
	}
	x, e := r.resolve(ctx, app)
	if e != nil {
		return Entry{}, e
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	id := app.AppName
	if old, ok := r.apps[id]; ok {
		if !reflect.DeepEqual(old, x) {
			return Entry{}, errors.New("APP_CONFLICT")
		}
		return entry(app), nil
	}
	next := map[string]registration{id: x}
	for k, v := range r.apps {
		next[k] = v
	}
	s, e := build(next)
	if e != nil {
		return Entry{}, e
	}
	data, e := json.Marshal(x)
	if e != nil {
		return Entry{}, invalid
	}
	if r.store.Put(ctx, bucket, id+"/registration.json", data) != nil {
		return Entry{}, storage
	}
	r.apps = next
	r.index.Install(s)
	return entry(app), nil
}
func (r *Registry) Restore(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys, e := r.store.List(ctx, bucket)
	if e != nil {
		return e
	}
	next := map[string]registration{}
	for _, k := range keys {
		b, e := r.store.Get(ctx, bucket, k)
		if e != nil {
			return e
		}
		var reg registration
		if decode(b, &reg) != nil || k != reg.App.AppName+"/registration.json" {
			return invalid
		}
		x, e := r.resolve(ctx, reg.App)
		if e != nil {
			return e
		}
		if !reflect.DeepEqual(x, reg) {
			return invalid
		}
		next[reg.App.AppName] = x
	}
	s, e := build(next)
	if e != nil {
		return e
	}
	r.apps = next
	r.index.Install(s)
	return nil
}

// Detail returns a detached copy so callers cannot mutate the registry.
func (r *Registry) Detail(id string) (any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	x, ok := r.apps[id]
	if !ok {
		return nil, false
	}
	b, _ := json.Marshal(x.App)
	a, _ := Parse(b)
	return struct {
		c.AppDefinition
		State string `json:"state"`
	}{a, "ACTIVE"}, true
}
