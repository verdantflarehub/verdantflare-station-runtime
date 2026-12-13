package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestQueryScalarAndRange(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/query":
			if r.URL.Query().Get("query") == "empty" {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1765600000,"21180"]}]}}`))
		case "/api/v1/query_range":
			if r.URL.Query().Get("step") != "60" {
				t.Errorf("step = %q", r.URL.Query().Get("step"))
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1765600000,"100"],[1765600060,"250"]]}]}}`))
		}
	}))
	defer srv.Close()
	c := NewPromClient(srv.URL, time.Second)
	v, ok, err := c.QueryScalar(context.Background(), "x")
	if err != nil || !ok || v != 21180 {
		t.Fatalf("scalar = %v %v %v", v, ok, err)
	}
	if _, ok, err := c.QueryScalar(context.Background(), "empty"); err != nil || ok {
		t.Fatalf("empty scalar ok=%v err=%v", ok, err)
	}
	pts, err := c.QueryRange(context.Background(), "y", time.Unix(1765600000, 0), time.Unix(1765600060, 0), time.Minute)
	if err != nil || len(pts) != 2 || pts[1].Value != 250 || !pts[1].At.Equal(time.Unix(1765600060, 0)) {
		t.Fatalf("range = %+v err=%v", pts, err)
	}
}
