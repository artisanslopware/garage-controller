package server

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProbes(t *testing.T) {
	ready := false
	server := New(":8080", func() bool { return ready }, slog.Default())
	for _, tc := range []struct {
		path   string
		ready  bool
		status int
	}{
		{"/healthz", false, http.StatusOK},
		{"/readyz", false, http.StatusServiceUnavailable},
		{"/healthz", true, http.StatusOK},
		{"/readyz", true, http.StatusOK},
	} {
		ready = tc.ready
		recorder := httptest.NewRecorder()
		server.http.Handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if recorder.Code != tc.status {
			t.Errorf("%s (ready=%t) status = %d, want %d", tc.path, ready, recorder.Code, tc.status)
		}
	}
}

func TestHTTPErrorLog(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelError}))
	server := New(":8080", func() bool { return true }, logger)
	server.http.ErrorLog.Print("probe error")
	var entry map[string]any
	if err := json.Unmarshal(out.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["level"] != "ERROR" || entry["msg"] != "probe error" {
		t.Fatalf("unexpected log: %s", out.String())
	}
}
