package pluginloader

import (
	"crypto/sha256"
	"debug/buildinfo"
	"debug/elf"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"plugin"
	"runtime"
	"sync"
	"triggerEngine/internal/app"
	api "triggerEngine/pkg/taskapi"
)

type entry struct {
	sha     string
	p       *plugin.Plugin
	symbols map[string]plugin.Symbol
}
type Loader struct {
	Dir   string
	mu    sync.Mutex
	files map[string]*entry
	bySHA map[string]*entry
}

func (l *Loader) open(name, want string) (*entry, error) {
	if !app.Safe(name) {
		return nil, errors.New("INVALID_ARTIFACT")
	}
	path := filepath.Join(l.Dir, name)
	fi, e := os.Lstat(path)
	if e != nil {
		return nil, e
	}
	if !fi.Mode().IsRegular() || fi.Size() <= 0 || fi.Size() > 256<<20 {
		return nil, errors.New("INVALID_ARTIFACT")
	}
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	h := sha256.New()
	if _, e = io.Copy(h, f); e != nil {
		return nil, e
	}
	sha := hex.EncodeToString(h.Sum(nil))
	if want != "" && sha != want {
		return nil, errors.New("ARTIFACT_CORRUPTED")
	}
	if cached := l.bySHA[sha]; cached != nil {
		return cached, nil
	}
	ef, e := elf.NewFile(f)
	if e != nil || ef.Type != elf.ET_DYN || ef.Machine != elf.EM_X86_64 || runtime.GOARCH != "amd64" {
		return nil, errors.New("INVALID_ELF")
	}
	bi, e := buildinfo.Read(f)
	if e != nil || bi.GoVersion != runtime.Version() {
		return nil, errors.New("INVALID_PLUGIN_ABI")
	}
	log.Printf("so=%s sha256=%s", name, sha)
	p, e := plugin.Open(path)
	if e != nil {
		return nil, e
	}
	return &entry{sha, p, map[string]plugin.Symbol{}}, nil
}
func (l *Loader) Lookup(name, symbol, want string, builder bool) (plugin.Symbol, string, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.files == nil {
		l.files = map[string]*entry{}
		l.bySHA = map[string]*entry{}
	}
	x := l.files[name]
	cold := x == nil
	if cold {
		var e error
		x, e = l.open(name, want)
		if e != nil {
			return nil, "", cold, e
		}
		l.files[name] = x
		l.bySHA[x.sha] = x
	}
	if want != "" && x.sha != want {
		return nil, "", cold, errors.New("ARTIFACT_CORRUPTED")
	}
	v := x.symbols[symbol]
	if v == nil {
		var e error
		v, e = x.p.Lookup(symbol)
		if e != nil {
			return nil, "", cold, errors.New("FUNCTION_NOT_FOUND")
		}
		x.symbols[symbol] = v
	}
	_, task := v.(api.FuncHandler)
	_, msg := v.(api.MessageBuilder)
	if builder && !msg || !builder && !task {
		return nil, "", cold, errors.New("INVALID_FUNCTION_ABI")
	}
	return v, x.sha, cold, nil
}
