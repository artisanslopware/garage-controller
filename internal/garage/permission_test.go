package garage

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestBucketPermissions(t *testing.T) {
	const requestBody = `{"bucketId":"bucket","accessKeyId":"GK1","permissions":{"read":true,"write":false,"owner":true}}`
	for _, test := range []struct {
		name, path, response string
		want                 BucketPermissions
	}{
		{
			name: "grant", path: "/v2/AllowBucketKey",
			response: `{"id":"bucket","keys":[
 {"accessKeyId":"GK2","permissions":{"read":false,"write":false,"owner":false}},
 {"accessKeyId":"GK1","permissions":{"read":true,"write":true,"owner":true}}
 ]}`,
			want: BucketPermissions{Read: true, Write: true, Owner: true},
		},
		{
			name: "revoke", path: "/v2/DenyBucketKey",
			response: `{"id":"bucket","keys":[
 {"accessKeyId":"GK1","permissions":{"read":false,"write":true,"owner":false}}
 ]}`,
			want: BucketPermissions{Write: true},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer admin-token" {
					t.Error("missing authorization")
				}
				switch r.Method + " " + r.RequestURI {
				case "POST " + test.path:
					body, err := io.ReadAll(r.Body)
					if err != nil || strings.TrimSpace(string(body)) != requestBody || r.Header.Get("Content-Type") != "application/json" {
						t.Error("unexpected permission change")
					}
				case "GET /v2/GetBucketInfo?id=bucket":
				default:
					t.Error("unexpected request")
				}
				_, _ = io.WriteString(w, test.response)
			}))
			defer server.Close()
			c := keyTestClient(t, server)
			op := c.AllowBucketKey
			if test.name == "revoke" {
				op = c.DenyBucketKey
			}
			if err := op(t.Context(), "bucket", "GK1", BucketPermissions{Read: true, Owner: true}); err != nil {
				t.Fatal(err)
			}
			got, err := c.GetBucketKeyPermissions(t.Context(), "bucket", "GK1")
			if err != nil || got != test.want {
				t.Fatalf("permissions = %+v, err = %v", got, err)
			}
			got, err = c.GetBucketKeyPermissions(t.Context(), "bucket", "other")
			if err != nil || got != (BucketPermissions{}) {
				t.Fatal("unexpected permission for unrelated key")
			}
		})
	}
}

func TestPermissionChangeLostResponse(t *testing.T) {
	var granted atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/AllowBucketKey", "/v2/DenyBucketKey":
			granted.Store(r.URL.Path == "/v2/AllowBucketKey")
			panic(http.ErrAbortHandler)
		case "/v2/GetBucketInfo":
			if granted.Load() {
				_, _ = io.WriteString(w, `{"id":"b","keys":[{"accessKeyId":"k","permissions":{"read":true,"write":false,"owner":false}}]}`)
			} else {
				_, _ = io.WriteString(w, `{"id":"b","keys":[]}`)
			}
		default:
			t.Error("unexpected request")
		}
	}))
	defer server.Close()
	for _, allow := range []bool{true, false} {
		c := keyTestClient(t, server)
		op := c.AllowBucketKey
		if !allow {
			op = c.DenyBucketKey
		}
		if err := op(t.Context(), "b", "k", BucketPermissions{Read: true}); err == nil {
			t.Fatal("expected lost response")
		}
		got, err := keyTestClient(t, server).GetBucketKeyPermissions(t.Context(), "b", "k")
		if err != nil || got != (BucketPermissions{Read: allow}) {
			t.Fatal("unexpected observed permissions")
		}
	}
}

func TestPermissionFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"missing bucket", 404, `{"code":"NoSuchBucket"}`, ErrNoSuchBucket},
		{"missing key", 404, `{"code":"NoSuchAccessKey"}`, ErrNoSuchAccessKey},
		{"proxy", 404, "sensitive", nil},
		{"server", 503, `{"code":"NoSuchBucket","message":"sensitive"}`, nil},
		{"redirect", 307, "", nil},
		{"wrong bucket", 200, `{"id":"other","keys":[]}`, nil},
		{"missing keys", 200, `{"id":"b"}`, nil},
		{"partial grant", 200, `{"id":"b","keys":[{"accessKeyId":"k","permissions":{"read":true}}]}`, nil},
		{"duplicate key", 200, `{"id":"b","keys":[
 {"accessKeyId":"k","permissions":{"read":true,"write":false,"owner":false}},
 {"accessKeyId":"k","permissions":{"read":false,"write":true,"owner":false}}
 ]}`, nil},
		{"invalid JSON", 200, `{"id":`, nil},
		{"empty", 204, "", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/unexpected" {
					t.Error("redirect followed")
				}
				w.Header().Set("Location", "/unexpected")
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			c := keyTestClient(t, server)
			ctx := t.Context()
			_, lookup := c.GetBucketKeyPermissions(ctx, "b", "k")
			mask := BucketPermissions{Write: true}
			for _, err := range []error{lookup, c.AllowBucketKey(ctx, "b", "k", mask), c.DenyBucketKey(ctx, "b", "k", mask)} {
				if err == nil || strings.Contains(fmt.Sprintf("%#v", err), "sensitive") {
					t.Fatal("expected sanitized error")
				}
				if test.want != nil && !errors.Is(err, test.want) {
					t.Fatal(err)
				}
				if test.want == nil && (errors.Is(err, ErrNoSuchAccessKey) || errors.Is(err, ErrNoSuchBucket)) {
					t.Fatal("unknown response interpreted as absence")
				}
			}
		})
	}
}

func TestPermissionNoMutation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") }))
	defer server.Close()
	c := keyTestClient(t, server)
	ctx := t.Context()
	if _, err := c.GetBucketKeyPermissions(ctx, "", "k"); err == nil {
		t.Fatal("missing bucket ID")
	}
	if err := c.AllowBucketKey(ctx, "b", "", BucketPermissions{Read: true}); err == nil {
		t.Fatal("missing key ID")
	}
	if err := c.DenyBucketKey(ctx, "b", "k", BucketPermissions{}); err != nil {
		t.Fatal(err)
	}
}
