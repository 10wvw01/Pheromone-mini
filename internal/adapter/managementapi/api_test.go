package managementapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"triggerEngine/internal/node/taskstate"
	c "triggerEngine/pkg/contract"
)

type fakeResources struct{}

func (fakeResources) Views() []c.ProcessResourceView {
	var v c.ProcessResourceView
	v.ProcessID = "replacement"
	return []c.ProcessResourceView{v}
}
func (fakeResources) Tasks(string, string) []taskstate.Record {
	return []taskstate.Record{{Finished: 123}}
}
func TestReaderSwap(t *testing.T) {
	m := http.NewServeMux()
	API(m, nil, nil, fakeResources{}, "")
	for path, want := range map[string]string{"/v1/resources": `"process_id":"replacement"`, "/v1/tasks": `"finished":123`} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if !strings.Contains(w.Body.String(), want) {
			t.Fatal(w.Body)
		}
	}
}
