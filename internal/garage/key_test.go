package garage

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func keyTestClient(t *testing.T, server *httptest.Server) *HTTPClient {
	t.Helper()
	client, err := NewHTTPClient(server.URL, "admin-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestKeyImportRecovery(t *testing.T) {
	var present atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer admin-token" {
			t.Error("missing authorization")
		}
		switch r.Method + " " + r.RequestURI {
		case "POST /v2/ImportKey":
			var body map[string]string
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["accessKeyId"] != "GK1" || body["secretAccessKey"] != "sensitive" || body["name"] != "backup" || len(body) != 3 {
				t.Error("unexpected import payload")
			}
			if present.Swap(true) {
				http.Error(w, `{"code":"KeyAlreadyExists"}`, http.StatusConflict)
				return
			}
			panic(http.ErrAbortHandler)
		case "GET /v2/GetKeyInfo?id=GK1&showSecretKey=true":
			if !present.Load() {
				http.Error(w, `{"code":"NoSuchAccessKey"}`, http.StatusNotFound)
				return
			}
			_, _ = fmt.Fprint(w, `{"accessKeyId":"GK1","name":"backup","secretAccessKey":"sensitive"}`)
		case "POST /v2/DeleteKey?id=GK1":
			if !present.Swap(false) {
				http.Error(w, `{"code":"NoSuchAccessKey"}`, http.StatusNotFound)
				return
			}
			_, _ = fmt.Fprint(w, "null")
		default:
			t.Error("unexpected request")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	ctx := t.Context()
	client := keyTestClient(t, server)
	sensitiveDigest := SecretDigest("sensitive")
	if _, _, err := client.GetKeyInfo(ctx, "GK1", sensitiveDigest); !errors.Is(err, ErrNoSuchAccessKey) {
		t.Fatal(err)
	}
	if _, err := client.ImportKey(ctx, "GK1", "sensitive", "backup"); err == nil || errors.Is(err, ErrKeyAlreadyExists) || !present.Load() {
		t.Fatal("expected ambiguous import")
	}
	client = keyTestClient(t, server)
	if _, err := client.ImportKey(ctx, "GK1", "sensitive", "backup"); !errors.Is(err, ErrKeyAlreadyExists) {
		t.Fatal(err)
	}
	for _, secret := range []string{"sensitive", "different"} {
		key, matches, err := client.GetKeyInfo(ctx, "GK1", SecretDigest(secret))
		if err != nil || matches != (secret == "sensitive") || key != (AccessKey{ID: "GK1", Name: "backup"}) {
			t.Fatal("unexpected key verification")
		}
	}
	for _, badDigest := range []string{"not-a-digest", strings.ToUpper(sensitiveDigest), sensitiveDigest[:63]} {
		if _, _, err := client.GetKeyInfo(ctx, "GK1", badDigest); err == nil {
			t.Fatalf("expected error for malformed digest %q", badDigest)
		}
	}
	for range 2 {
		if err := client.DeleteKey(ctx, "GK1"); err != nil {
			t.Fatal(err)
		}
	}
	if present.Load() {
		t.Fatal("key still present")
	}
}

func TestKeyResponses(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
	}{
		{"import", 200, `{"accessKeyId":"GK1","name":"backup"}`},
		{"wrong ID", 200, `{"accessKeyId":"other","secretAccessKey":"sensitive"}`},
		{"malformed", 200, `{"secretAccessKey":"sensitive"`},
		{"proxy", 404, "sensitive"},
		{"unavailable", 503, `{"code":"NoSuchAccessKey","message":"sensitive"}`},
		{"wrong conflict", 409, `{"code":"sensitive","message":"sensitive"}`},
		{"redirect", 307, "sensitive"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirect" {
					t.Error("followed redirect")
					return
				}
				w.Header().Set("Location", "/redirect")
				w.WriteHeader(test.status)
				_, _ = fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			c := keyTestClient(t, server)
			ctx := t.Context()
			key, err := c.ImportKey(ctx, "GK1", "sensitive", "backup")
			if test.name == "import" {
				if err != nil || key != (AccessKey{ID: "GK1", Name: "backup"}) {
					t.Fatal("unexpected import result")
				}
			} else {
				checkKeyFailure(t, err)
			}
			_, _, err = c.GetKeyInfo(ctx, "GK1", SecretDigest("sensitive"))
			checkKeyFailure(t, err)
			if test.status >= 300 {
				checkKeyFailure(t, c.DeleteKey(ctx, "GK1"))
			}
		})
	}
}

func TestUpdateKey(t *testing.T) {
	expires := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	var step int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.RequestURI != "/v2/UpdateKey?id=GK1" {
			t.Errorf("unexpected request %s %s", r.Method, r.RequestURI)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		step++
		switch step {
		case 1:
			if body["name"] != "custom" || body["expiration"] != "2030-01-02T03:04:05Z" {
				t.Errorf("unexpected update #1 body: %#v", body)
			}
			_, _ = fmt.Fprint(w, `{"accessKeyId":"GK1","name":"custom","permissions":{"createBucket":true},"expiration":"2030-01-02T03:04:05Z","expired":false}`)
		case 2:
			if body["neverExpires"] != true {
				t.Errorf("unexpected update #2 body: %#v", body)
			}
			_, _ = fmt.Fprint(w, `{"accessKeyId":"GK1","name":"custom","permissions":{"createBucket":false},"expiration":null,"expired":false}`)
		default:
			t.Errorf("unexpected step %d", step)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	client := keyTestClient(t, server)
	name := "custom"
	updated, err := client.UpdateKey(t.Context(), "GK1", UpdateKeyRequest{
		Name:       &name,
		Allow:      &AccessKeyPermissions{CreateBucket: true},
		Expiration: &expires,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Name != "custom" || !updated.Permissions.CreateBucket || updated.Expiration == nil || !updated.Expiration.Equal(expires) {
		t.Fatalf("updated #1 = %#v", updated)
	}

	updated, err = client.UpdateKey(t.Context(), "GK1", UpdateKeyRequest{
		Deny:         &AccessKeyPermissions{CreateBucket: true},
		NeverExpires: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Permissions.CreateBucket || updated.Expiration != nil {
		t.Fatalf("updated #2 = %#v", updated)
	}

	if _, err := client.UpdateKey(t.Context(), "GK1", UpdateKeyRequest{Expiration: &expires, NeverExpires: true}); err == nil {
		t.Fatal("expected validation error when both expiration and neverExpires are set")
	}
}

func checkKeyFailure(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, ErrNoSuchAccessKey) || errors.Is(err, ErrKeyAlreadyExists) {
		t.Fatal("expected unresolved failure")
	}
	if strings.Contains(fmt.Sprintf("%v %#v", err, err), "sensitive") {
		t.Fatal("credential leaked")
	}
}

func TestKeyResponseBounds(t *testing.T) {
	t.Run("rejects oversized key responses without leaking body", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"accessKeyId":"GK1","secretAccessKey":"sensitive-%s"}`, strings.Repeat("a", 128))
		}))
		defer server.Close()

		client := keyTestClient(t, server)
		client.maxResponseBytes = 64

		_, _, err := client.GetKeyInfo(t.Context(), "GK1", SecretDigest("sensitive"))
		checkKeyFailure(t, err)
		if !errors.Is(err, ErrResponseTooLarge) {
			t.Fatalf("GetKeyInfo() error = %v, want %v", err, ErrResponseTooLarge)
		}
	})

	t.Run("truncated 404 NoSuchAccessKey never confirms absence", func(t *testing.T) {
		prefix := `{"code":"NoSuchAccessKey","message":"missing"}`
		oversized := prefix + strings.Repeat(" ", maxAPIErrorBodyLength-len(prefix)+1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(w, oversized)
		}))
		defer server.Close()

		client := keyTestClient(t, server)
		_, _, err := client.GetKeyInfo(t.Context(), "GK1", SecretDigest("sensitive"))
		checkKeyFailure(t, err)
	})
}
