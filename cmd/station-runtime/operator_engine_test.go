package main

import (
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/operatorengine"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRuntimeControlMuxOperatorRoute(t *testing.T) {
	scheduler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(418) })
	mux := runtimeControlMux(scheduler, &operatorengine.Handler{})
	for path, want := range map[string]int{operatorengine.PathPrefix + "image-sr/status": 503, "/internal/v1/gpu/leases": 418} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Fatalf("%s: got %d want %d", path, w.Code, want)
		}
	}
}
