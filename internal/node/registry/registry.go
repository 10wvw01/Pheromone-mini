package registry

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"sync"
	"triggerEngine/internal/node/trigger"
	c "triggerEngine/pkg/contract"
)

const bucket = "event-task-groups"

type Store interface {
	List(context.Context, string) ([]string, error)
	Get(context.Context, string, string) ([]byte, error)
	Put(context.Context, string, string, []byte) error
}
type Artifacts interface {
	Get(context.Context, string, string) (c.Artifact, error)
}
type Source interface {
	Subscribe(context.Context, string, []string, func()) error
}
type Entry struct {
	c.Group
	State   string `json:"state"`
	TasksN  int    `json:"task_count"`
	EventsN int    `json:"event_count"`
}
type Registry struct {
	mu     sync.Mutex
	groups map[string]Entry
	owners map[string]string
	store  Store
	art    Artifacts
	index  *trigger.Index
	source Source
}

func New(s Store, a Artifacts, i *trigger.Index, b Source) *Registry {
	return &Registry{groups: map[string]Entry{}, owners: map[string]string{}, store: s, art: a, index: i, source: b}
}
func (r *Registry) List() map[string]Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := map[string]Entry{}
	for k, v := range r.groups {
		m[k] = v
	}
	return m
}

var name = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_-]{0,126}$")
var event = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_-]*([.][A-Za-z_][A-Za-z0-9_-]*)*$")
var invalid = errors.New("INVALID_CONFIG")

func (r *Registry) Register(ctx context.Context, g c.Group, restore bool) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var zero Entry
	old, exists := r.groups[g.Name]
	if exists {
		if !reflect.DeepEqual(old.Group, g) {
			return zero, errors.New("GROUP_CONFLICT")
		}
		if old.State == "ACTIVE" {
			return old, nil
		}
	}
	if !name.MatchString(g.Name) || len(g.Tasks) == 0 {
		return zero, invalid
	}
	defs := map[string]trigger.Rule{}
	rules := map[string][]trigger.Rule{}
	var names []string
	for _, d := range g.Tasks {
		if !name.MatchString(d.Name) || !name.MatchString(d.Func) || defs[d.Name].Group != "" || d.Resource.Cores < 0.001 || d.Resource.Cores > 100000 || d.Resource.MB <= 0 || d.Resource.MB > 1<<40 {
			return zero, invalid
		}
		a, e := r.art.Get(ctx, g.Name, d.SO)
		if e != nil {
			return zero, e
		}
		defs[d.Name] = trigger.Rule{Group: g.Name, Def: d, Artifact: a}
	}
	for _, m := range g.Mappings {
		if !event.MatchString(m.Event) || len(m.Targets) == 0 || rules[m.Event] != nil {
			return zero, invalid
		}
		if o := r.owners[m.Event]; o != "" && o != g.Name {
			return zero, errors.New("EVENT_CONFLICT")
		}
		for _, t := range m.Targets {
			d, ok := defs[t]
			if !ok {
				return zero, invalid
			}
			rules[m.Event] = append(rules[m.Event], d)
			delete(defs, t)
		}
		names = append(names, m.Event)
	}
	if len(defs) > 0 {
		return zero, invalid
	}
	if !restore && !exists {
		b, _ := json.Marshal(g)
		if e := r.store.Put(ctx, bucket, g.Name+".json", b); e != nil {
			return zero, e
		}
	}
	entry := Entry{g, "PENDING", len(g.Tasks), len(names)}
	r.groups[g.Name] = entry
	for _, n := range names {
		r.owners[n] = g.Name
	}
	if e := r.source.Subscribe(ctx, g.Name, names, func() { r.index.Install(rules) }); e != nil {
		return entry, e
	}
	entry.State = "ACTIVE"
	r.groups[g.Name] = entry
	return entry, nil
}
func (r *Registry) Restore(ctx context.Context) error {
	ks, e := r.store.List(ctx, bucket)
	if e != nil {
		return e
	}
	for _, k := range ks {
		b, e := r.store.Get(ctx, bucket, k)
		if e != nil {
			return e
		}
		var g c.Group
		if json.Unmarshal(b, &g) != nil || k != g.Name+".json" {
			return invalid
		}
		if _, e = r.Register(ctx, g, true); e != nil {
			return e
		}
	}
	return nil
}
