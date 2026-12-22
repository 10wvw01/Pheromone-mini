package managementapi

import (
	"crypto/subtle"
	"errors"
	"io"
	"io/fs"
	"net/http"
	h "triggerEngine/internal/communication/http"
	"triggerEngine/internal/node/artifact"
	"triggerEngine/internal/node/registry"
	"triggerEngine/internal/node/taskstate"
	c "triggerEngine/pkg/contract"
)

func result(w http.ResponseWriter, v any, e error) {
	status := 200
	if e != nil {
		switch e.Error() {
		case "INVALID_CONFIG", "INVALID_ARGUMENT", "INVALID_ELF":
			status = 400
		case "APP_CONFLICT", "BUCKET_CONFLICT", "ARTIFACT_CONFLICT":
			status = 409
		default:
			status = 503
			if errors.Is(e, fs.ErrNotExist) {
				status = 404
				e = errors.New("ARTIFACT_NOT_FOUND")
			}
		}
	}
	h.Send(w, status, v, e)
}

type ResourceReader interface {
	Views() []c.ProcessResourceView
	Tasks(string, string) []taskstate.Record
}

func API(m *http.ServeMux, a *artifact.Manager, g *registry.Registry, l ResourceReader, token string) {
	auth := func(w http.ResponseWriter, r *http.Request) bool {
		if token == "" || subtle.ConstantTimeCompare([]byte("Bearer "+token), []byte(r.Header.Get("Authorization"))) != 1 {
			h.Send(w, 401, nil, errors.New("UNAUTHORIZED"))
			return false
		}
		return true
	}
	m.HandleFunc("POST /v1/artifacts", func(w http.ResponseWriter, r *http.Request) {
		if !auth(w, r) {
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 130<<20)
		f, head, e := r.FormFile("file")
		if e != nil {
			h.Send(w, 400, nil, e)
			return
		}
		defer f.Close()
		b, e := io.ReadAll(f)
		if e != nil {
			h.Send(w, 400, nil, e)
			return
		}
		v := r.FormValue
		p := c.Platform{ABI: v("abi_version"), Build: v("build_id"), Go: v("go_version"), OS: v("os"), Arch: v("arch")}
		x, e := a.Upload(r.Context(), v("app_name"), head.Filename, p, b)
		result(w, x, e)
	})
	m.HandleFunc("GET /v1/artifacts/{g}/{n}", func(w http.ResponseWriter, r *http.Request) {
		x, e := a.Get(r.Context(), r.PathValue("g"), r.PathValue("n"))
		result(w, x, e)
	})
	m.HandleFunc("POST /v1/apps", func(w http.ResponseWriter, r *http.Request) {
		if !auth(w, r) {
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
		v, parseErr := registry.Parse(raw)
		if err != nil || parseErr != nil {
			result(w, nil, errors.New("INVALID_CONFIG"))
			return
		}
		x, e := g.Register(r.Context(), v)
		result(w, x, e)
	})
	m.HandleFunc("GET /v1/apps", func(w http.ResponseWriter, r *http.Request) { result(w, g.List(), nil) })
	m.HandleFunc("GET /v1/apps/{g}", func(w http.ResponseWriter, r *http.Request) {
		x, ok := g.Detail(r.PathValue("g"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		result(w, x, nil)
	})
	for _, path := range []string{"GET /v1/processes", "GET /v1/resources"} {
		m.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) { result(w, l.Views(), nil) })
	}
	m.HandleFunc("GET /v1/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		x := l.Tasks("", r.PathValue("id"))
		if len(x) == 0 {
			http.NotFound(w, r)
			return
		}
		result(w, x[0], nil)
	})
	m.HandleFunc("GET /v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		result(w, l.Tasks(r.URL.Query().Get("session_id"), ""), nil)
	})
}
