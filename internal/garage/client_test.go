package garage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPClientBucketOperations(t *testing.T) {
	tests := []struct {
		name           string
		method         string
		requestPath    string
		requestBody    string
		responseBody   string
		responseCode   int
		hasRequestBody bool
		call           func(context.Context, *HTTPClient) error
	}{
		{
			name:         "get bucket by alias with key local aliases",
			method:       http.MethodGet,
			requestPath:  "/v2/GetBucketInfo?globalAlias=logs",
			responseBody: `{"id":"bucket-id","globalAliases":["logs"],"keys":[{"accessKeyId":"GK1","bucketLocalAliases":["local-logs"]}]}`,
			call: func(ctx context.Context, client *HTTPClient) error {
				bucket, err := client.GetBucketInfo(ctx, BucketReference{GlobalAlias: "logs"})
				if err != nil {
					return err
				}
				if bucket.ID != "bucket-id" {
					return fmt.Errorf("bucket ID = %q, want bucket-id", bucket.ID)
				}
				if len(bucket.LocalAliases) != 1 || bucket.LocalAliases[0] != (LocalAlias{AccessKeyID: "GK1", Alias: "local-logs"}) {
					return fmt.Errorf("local aliases = %+v, want GK1/local-logs", bucket.LocalAliases)
				}
				return nil
			},
		},
		{
			name:           "create bucket",
			method:         http.MethodPost,
			requestPath:    "/v2/CreateBucket",
			requestBody:    `{"globalAlias":"logs"}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				bucket, err := client.CreateBucket(ctx, "logs")
				if err != nil {
					return err
				}
				if bucket.ID != "bucket-id" {
					return fmt.Errorf("bucket ID = %q, want bucket-id", bucket.ID)
				}
				return nil
			},
		},
		{
			name:           "add bucket alias",
			method:         http.MethodPost,
			requestPath:    "/v2/AddBucketAlias",
			requestBody:    `{"bucketId":"bucket-id","globalAlias":"logs"}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["gc-uid-1","logs"],"keys":[]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				bucket, err := client.AddBucketAlias(ctx, "bucket-id", "logs")
				if err != nil {
					return err
				}
				if bucket.ID != "bucket-id" || len(bucket.GlobalAliases) != 2 {
					return fmt.Errorf("bucket = %+v", bucket)
				}
				return nil
			},
		},
		{
			name:           "remove bucket alias",
			method:         http.MethodPost,
			requestPath:    "/v2/RemoveBucketAlias",
			requestBody:    `{"bucketId":"bucket-id","globalAlias":"gc-uid-1"}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				bucket, err := client.RemoveBucketAlias(ctx, "bucket-id", "gc-uid-1")
				if err != nil {
					return err
				}
				if bucket.ID != "bucket-id" || len(bucket.GlobalAliases) != 1 || bucket.GlobalAliases[0] != "logs" {
					return fmt.Errorf("bucket = %+v", bucket)
				}
				return nil
			},
		},
		{
			name:           "update bucket quotas",
			method:         http.MethodPost,
			requestPath:    "/v2/UpdateBucket?id=bucket-id",
			requestBody:    `{"quotas":{"maxSize":1024,"maxObjects":null}}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[],"quotas":{"maxSize":1024,"maxObjects":null}}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				maxSize := uint64(1024)
				bucket, err := client.UpdateBucket(ctx, "bucket-id", BucketUpdate{Quotas: &BucketQuotas{MaxSize: &maxSize}})
				if err != nil {
					return err
				}
				if bucket.Quotas.MaxSize == nil || *bucket.Quotas.MaxSize != 1024 || bucket.Quotas.MaxObjects != nil {
					return fmt.Errorf("quotas = %+v", bucket.Quotas)
				}
				return nil
			},
		},
		{
			name:           "update bucket websiteAccess and corsRules",
			method:         http.MethodPost,
			requestPath:    "/v2/UpdateBucket?id=bucket-id",
			requestBody:    `{"websiteAccess":{"enabled":true,"indexDocument":"index.html","errorDocument":"404.html","routingRules":[{"Condition":{"HttpErrorCodeReturnedEquals":404,"KeyPrefixEquals":"docs/"},"Redirect":{"HostName":"example.com","Protocol":"https","HttpRedirectCode":301,"ReplaceKeyPrefixWith":"guide/"}}]},"corsRules":[{"ID":"r1","MaxAgeSeconds":600,"AllowedOrigin":["https://example.com"],"AllowedMethod":["GET","PUT"],"AllowedHeader":["*"],"ExposeHeader":["ETag"]}]}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[],"websiteAccess":true,"websiteConfig":{"indexDocument":"index.html","errorDocument":"404.html","routingRules":[{"Condition":{"HttpErrorCodeReturnedEquals":404,"KeyPrefixEquals":"docs/"},"Redirect":{"HostName":"example.com","Protocol":"https","HttpRedirectCode":301,"ReplaceKeyPrefixWith":"guide/"}}]},"corsRules":[{"ID":"r1","MaxAgeSeconds":600,"AllowedOrigin":["https://example.com"],"AllowedMethod":["GET","PUT"],"AllowedHeader":["*"],"ExposeHeader":["ETag"]}]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				indexDoc := "index.html"
				errorDoc := "404.html"
				code404 := int32(404)
				code301 := int32(301)
				prefix := "docs/"
				replacePrefix := "guide/"
				maxAge := int64(600)
				routingRules := []BucketWebsiteRoutingRule{{
					Condition: &BucketWebsiteCondition{HTTPErrorCodeReturnedEquals: &code404, KeyPrefixEquals: &prefix},
					Redirect:  BucketWebsiteRedirect{HostName: "example.com", Protocol: "https", HTTPRedirectCode: &code301, ReplaceKeyPrefixWith: &replacePrefix},
				}}
				corsRules := []BucketCORSRule{{
					ID:             "r1",
					MaxAgeSeconds:  &maxAge,
					AllowedOrigins: []string{"https://example.com"},
					AllowedMethods: []string{"GET", "PUT"},
					AllowedHeaders: []string{"*"},
					ExposeHeaders:  []string{"ETag"},
				}}
				bucket, err := client.UpdateBucket(ctx, "bucket-id", BucketUpdate{
					WebsiteAccess: &BucketWebsiteAccess{Enabled: true, IndexDocument: &indexDoc, ErrorDocument: &errorDoc, RoutingRules: &routingRules},
					CORSRules:     &corsRules,
				})
				if err != nil {
					return err
				}
				if !bucket.WebsiteAccess || bucket.WebsiteConfig == nil || bucket.WebsiteConfig.IndexDocument != "index.html" || len(bucket.WebsiteConfig.RoutingRules) != 1 || len(bucket.CORSRules) != 1 {
					return fmt.Errorf("bucket = %+v", bucket)
				}
				return nil
			},
		},
		{
			name:           "clear bucket websiteAccess and corsRules",
			method:         http.MethodPost,
			requestPath:    "/v2/UpdateBucket?id=bucket-id",
			requestBody:    `{"websiteAccess":{"enabled":false},"corsRules":[]}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[],"websiteAccess":false}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				var emptyCORS []BucketCORSRule
				bucket, err := client.UpdateBucket(ctx, "bucket-id", BucketUpdate{
					WebsiteAccess: &BucketWebsiteAccess{Enabled: false},
					CORSRules:     &emptyCORS,
				})
				if err != nil {
					return err
				}
				if bucket.WebsiteAccess || bucket.WebsiteConfig != nil || len(bucket.CORSRules) != 0 {
					return fmt.Errorf("bucket = %+v", bucket)
				}
				return nil
			},
		},
		{
			name:           "update bucket lifecycleRules with single and compound filters",
			method:         http.MethodPost,
			requestPath:    "/v2/UpdateBucket?id=bucket-id",
			requestBody:    `{"lifecycleRules":[{"ID":"expire-logs","Status":"Enabled","Filter":{"And":{"Prefix":"logs/","ObjectSizeGreaterThan":1024,"ObjectSizeLessThan":1048576}},"Expiration":{"Days":30},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}},{"ID":"archive-cutoff","Status":"Disabled","Filter":{"Prefix":"archive/"},"Expiration":{"Date":"2030-01-01"}}]}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[],"lifecycleRules":[{"ID":"expire-logs","Status":"Enabled","Filter":{"And":{"Prefix":"logs/","ObjectSizeGreaterThan":1024,"ObjectSizeLessThan":1048576}},"Expiration":{"Days":30},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}},{"ID":"archive-cutoff","Status":"Disabled","Filter":{"Prefix":"archive/"},"Expiration":{"Date":"2030-01-01"}}]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				logsPrefix := "logs/"
				archivePrefix := "archive/"
				sizeGT := int64(1024)
				sizeLT := int64(1048576)
				days := int64(30)
				rules := []BucketLifecycleRule{
					{
						ID:      "expire-logs",
						Enabled: true,
						Filter: &BucketLifecycleFilter{
							Prefix:                &logsPrefix,
							ObjectSizeGreaterThan: &sizeGT,
							ObjectSizeLessThan:    &sizeLT,
						},
						Expiration:                     &BucketLifecycleExpiration{Days: &days},
						AbortIncompleteMultipartUpload: &BucketLifecycleAbortIncompleteMPU{DaysAfterInitiation: 7},
					},
					{
						ID:         "archive-cutoff",
						Enabled:    false,
						Filter:     &BucketLifecycleFilter{Prefix: &archivePrefix},
						Expiration: &BucketLifecycleExpiration{Date: "2030-01-01"},
					},
				}
				bucket, err := client.UpdateBucket(ctx, "bucket-id", BucketUpdate{LifecycleRules: &rules})
				if err != nil {
					return err
				}
				if len(bucket.LifecycleRules) != 2 {
					return fmt.Errorf("lifecycleRules = %+v", bucket.LifecycleRules)
				}
				first := bucket.LifecycleRules[0]
				if first.ID != "expire-logs" || !first.Enabled || first.Filter == nil ||
					first.Filter.Prefix == nil || *first.Filter.Prefix != "logs/" ||
					first.Filter.ObjectSizeGreaterThan == nil || *first.Filter.ObjectSizeGreaterThan != 1024 ||
					first.Filter.ObjectSizeLessThan == nil || *first.Filter.ObjectSizeLessThan != 1048576 ||
					first.Expiration == nil || first.Expiration.Days == nil || *first.Expiration.Days != 30 ||
					first.AbortIncompleteMultipartUpload == nil || first.AbortIncompleteMultipartUpload.DaysAfterInitiation != 7 {
					return fmt.Errorf("first rule = %+v", first)
				}
				second := bucket.LifecycleRules[1]
				if second.ID != "archive-cutoff" || second.Enabled || second.Filter == nil ||
					second.Filter.Prefix == nil || *second.Filter.Prefix != "archive/" ||
					second.Expiration == nil || second.Expiration.Date != "2030-01-01" {
					return fmt.Errorf("second rule = %+v", second)
				}
				return nil
			},
		},
		{
			name:           "clear bucket lifecycleRules",
			method:         http.MethodPost,
			requestPath:    "/v2/UpdateBucket?id=bucket-id",
			requestBody:    `{"lifecycleRules":[]}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				var emptyLifecycle []BucketLifecycleRule
				bucket, err := client.UpdateBucket(ctx, "bucket-id", BucketUpdate{LifecycleRules: &emptyLifecycle})
				if err != nil {
					return err
				}
				if len(bucket.LifecycleRules) != 0 {
					return fmt.Errorf("lifecycleRules = %+v, want empty", bucket.LifecycleRules)
				}
				return nil
			},
		},
		{
			name:           "add bucket local alias",
			method:         http.MethodPost,
			requestPath:    "/v2/AddBucketAlias",
			requestBody:    `{"bucketId":"bucket-id","accessKeyId":"GK1","localAlias":"local-logs"}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[{"accessKeyId":"GK1","bucketLocalAliases":["local-logs"]}]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				bucket, err := client.AddBucketLocalAlias(ctx, "bucket-id", "GK1", "local-logs")
				if err != nil {
					return err
				}
				if len(bucket.LocalAliases) != 1 || bucket.LocalAliases[0] != (LocalAlias{AccessKeyID: "GK1", Alias: "local-logs"}) {
					return fmt.Errorf("local aliases = %+v", bucket.LocalAliases)
				}
				return nil
			},
		},
		{
			name:           "remove bucket local alias",
			method:         http.MethodPost,
			requestPath:    "/v2/RemoveBucketAlias",
			requestBody:    `{"bucketId":"bucket-id","accessKeyId":"GK1","localAlias":"local-logs"}`,
			responseBody:   `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			hasRequestBody: true,
			call: func(ctx context.Context, client *HTTPClient) error {
				bucket, err := client.RemoveBucketLocalAlias(ctx, "bucket-id", "GK1", "local-logs")
				if err != nil {
					return err
				}
				if len(bucket.LocalAliases) != 0 {
					return fmt.Errorf("local aliases = %+v, want empty", bucket.LocalAliases)
				}
				return nil
			},
		},
		{
			name:         "delete bucket",
			method:       http.MethodPost,
			requestPath:  "/v2/DeleteBucket?id=bucket-id",
			responseBody: "null",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.DeleteBucket(ctx, "bucket-id")
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != test.method {
					t.Errorf("method = %s, want %s", r.Method, test.method)
				}
				if r.URL.RequestURI() != test.requestPath {
					t.Errorf("request URI = %s, want %s", r.URL.RequestURI(), test.requestPath)
				}
				if r.Header.Get("Authorization") != "Bearer test-token" {
					t.Errorf("authorization = %q, want bearer token", r.Header.Get("Authorization"))
				}
				if r.Header.Get("Accept") != "application/json" {
					t.Errorf("accept = %q, want application/json", r.Header.Get("Accept"))
				}
				if test.hasRequestBody && r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("content type = %q, want application/json", r.Header.Get("Content-Type"))
				}

				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read request body: %v", err)
				}
				if string(body) != test.requestBody && string(body) != test.requestBody+"\n" {
					t.Errorf("request body = %q, want %q", string(body), test.requestBody)
				}

				w.Header().Set("Content-Type", "application/json")
				responseCode := test.responseCode
				if responseCode == 0 {
					responseCode = http.StatusOK
				}
				w.WriteHeader(responseCode)
				_, _ = io.WriteString(w, test.responseBody)
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatalf("NewHTTPClient() error = %v", err)
			}
			if err := test.call(context.Background(), client); err != nil {
				t.Fatalf("client call error = %v", err)
			}
		})
	}
}

func TestHTTPClientAPIError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"code":"BucketAlreadyExists","message":"bucket exists"}`)
	}))
	defer server.Close()

	client, err := NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatalf("NewHTTPClient() error = %v", err)
	}
	_, err = client.CreateBucket(context.Background(), "logs")
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want APIError", err)
	}
	if apiErr.StatusCode != http.StatusConflict || apiErr.Code != "BucketAlreadyExists" || !apiErr.Definitive {
		t.Fatalf("API error = %+v, want conflict response", apiErr)
	}
	if strings.Contains(apiErr.Error(), "bucket exists") {
		t.Fatalf("API error leaked raw message: %q", apiErr.Error())
	}
}

func TestHTTPClientClassifiesIntermediaryErrors(t *testing.T) {
	for _, test := range []struct {
		name       string
		statusCode int
		body       string
		definitive bool
	}{
		{name: "proxy timeout", statusCode: http.StatusGatewayTimeout, body: "upstream timeout"},
		{name: "Garage server rejection", statusCode: http.StatusInternalServerError, body: `{"code":"InternalError","message":"placement failed"}`, definitive: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.statusCode)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.CreateBucket(context.Background(), "logs")
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.Definitive != test.definitive {
				t.Fatalf("error = %#v, want definitive=%v", err, test.definitive)
			}
		})
	}
}

func TestHTTPClientRejectsEmptyCreateResponse(t *testing.T) {
	for _, test := range []struct {
		name         string
		status       int
		responseBody string
	}{
		{name: "empty JSON object", status: http.StatusOK, responseBody: `{}`},
		{name: "no content", status: http.StatusNoContent},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				if test.responseBody != "" {
					_, _ = io.WriteString(w, test.responseBody)
				}
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatalf("NewHTTPClient() error = %v", err)
			}
			_, err = client.CreateBucket(context.Background(), "logs")
			if err == nil || !strings.Contains(err.Error(), "empty bucket ID") {
				t.Fatalf("CreateBucket() error = %v, want empty bucket ID error", err)
			}
		})
	}
}

func TestHTTPClientBoundsAPIErrorBody(t *testing.T) {
	body := strings.Repeat("x", maxAPIErrorBodyLength+1024)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	client, err := NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatalf("NewHTTPClient() error = %v", err)
	}
	_, err = client.CreateBucket(context.Background(), "logs")
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want APIError", err)
	}
	if apiErr.StatusCode != http.StatusBadGateway || apiErr.Code != "" || apiErr.Definitive {
		t.Fatalf("API error = %+v, want sanitized 502 error", apiErr)
	}
	if strings.Contains(apiErr.Error(), "xxx") {
		t.Fatalf("API error leaked body: %q", apiErr.Error())
	}
}

func TestHTTPClientTruncatedErrorNeverConfirmsDomainOutcome(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		prefix     string
		call       func(context.Context, *HTTPClient) error
		forbidErr  error
	}{
		{
			name:       "truncated 404 NoSuchBucket",
			statusCode: http.StatusNotFound,
			prefix:     `{"code":"NoSuchBucket","message":"missing"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "b1"})
				return err
			},
			forbidErr: ErrNoSuchBucket,
		},
		{
			name:       "truncated 409 BucketAlreadyExists",
			statusCode: http.StatusConflict,
			prefix:     `{"code":"BucketAlreadyExists","message":"exists"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.CreateBucket(ctx, "logs")
				return err
			},
			forbidErr: ErrBucketAlreadyExists,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			oversized := tc.prefix + strings.Repeat(" ", maxAPIErrorBodyLength-len(tc.prefix)+1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = io.WriteString(w, oversized)
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			gotErr := tc.call(t.Context(), client)
			if gotErr == nil {
				t.Fatal("expected error, got nil")
			}
			if errors.Is(gotErr, tc.forbidErr) {
				t.Fatalf("truncated error classified as %v: %v", tc.forbidErr, gotErr)
			}
			var apiErr *APIError
			if !errors.As(gotErr, &apiErr) || apiErr.Definitive || apiErr.Code != "" {
				t.Fatalf("apiErr = %#v, want unclassified non-definitive APIError", apiErr)
			}
		})
	}
}

func TestHTTPClientParsesStructuredAndUnstructuredErrors(t *testing.T) {
	tests := []struct {
		name           string
		body           string
		wantCode       string
		wantDefinitive bool
		wantSentinel   error
	}{
		{
			name:           "Garage alias validation",
			body:           `{"code":"InvalidRequest","message":"BAD_NAME: Invalid bucket name: contains an invalid character"}`,
			wantCode:       "InvalidRequest",
			wantDefinitive: true,
			wantSentinel:   ErrInvalidBucketAlias,
		},
		{
			name: "non JSON proxy response",
			body: "upstream unavailable",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatalf("NewHTTPClient() error = %v", err)
			}
			_, err = client.CreateBucket(context.Background(), "logs")
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("error = %v, want APIError", err)
			}
			if apiErr.Code != test.wantCode || apiErr.Definitive != test.wantDefinitive {
				t.Fatalf("API error = %+v", apiErr)
			}
			if test.wantSentinel != nil && !errors.Is(err, test.wantSentinel) {
				t.Fatalf("error = %v, want sentinel %v", err, test.wantSentinel)
			}
			if strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), "upstream unavailable") ||
				strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), "BAD_NAME") {
				t.Fatalf("error leaked raw response body: %v", err)
			}
		})
	}
}

func TestHTTPClientSanitizesDiagnosticsAcrossAllClients(t *testing.T) {
	const tokenMarker = "adm-token-id.super-secret-marker-value"
	const s3SecretMarker = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	cases := []struct {
		name   string
		status int
		body   func(auth string) string
	}{
		{
			name:   "502 plain text echoing Authorization",
			status: http.StatusBadGateway,
			body:   func(auth string) string { return "upstream 502 reflected: " + auth },
		},
		{
			name:   "502 JSON echoing Authorization",
			status: http.StatusBadGateway,
			body:   func(auth string) string { return fmt.Sprintf(`{"code":"BadGateway","message":"reflected %s"}`, auth) },
		},
		{
			name:   "400 valid Garage code with echoed Authorization in message",
			status: http.StatusBadRequest,
			body: func(auth string) string {
				return fmt.Sprintf(`{"code":"InvalidRequest","message":"bad request %s"}`, auth)
			},
		},
		{
			name:   "400 credential in code field",
			status: http.StatusBadRequest,
			body:   func(auth string) string { return fmt.Sprintf(`{"code":%q,"message":%q}`, auth, auth) },
		},
		{
			name:   "400 64-hex S3 secret in code field",
			status: http.StatusBadRequest,
			body:   func(string) string { return fmt.Sprintf(`{"code":%q,"message":%q}`, s3SecretMarker, tokenMarker) },
		},
		{
			name:   "500 structured error echoing Authorization",
			status: http.StatusInternalServerError,
			body:   func(auth string) string { return fmt.Sprintf(`{"code":"InternalError","message":"internal %s"}`, auth) },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body(r.Header.Get("Authorization")))
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, tokenMarker, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			calls := []struct {
				name string
				fn   func() error
			}{
				{"GetBucketInfo", func() error { _, err := client.GetBucketInfo(ctx, BucketReference{ID: "b1"}); return err }},
				{"CreateBucket", func() error { _, err := client.CreateBucket(ctx, "logs"); return err }},
				{"UpdateBucket", func() error { _, err := client.UpdateBucket(ctx, "b1", BucketUpdate{}); return err }},
				{"AddBucketAlias", func() error { _, err := client.AddBucketAlias(ctx, "b1", "logs"); return err }},
				{"RemoveBucketAlias", func() error { _, err := client.RemoveBucketAlias(ctx, "b1", "logs"); return err }},
				{"DeleteBucket", func() error { return client.DeleteBucket(ctx, "b1") }},
				{"GetKeyInfo", func() error {
					_, _, err := client.GetKeyInfo(ctx, "GK0123456789abcdef01234567", SecretDigest(s3SecretMarker))
					return err
				}},
				{"ImportKey", func() error {
					_, err := client.ImportKey(ctx, "GK0123456789abcdef01234567", s3SecretMarker, "app")
					return err
				}},
				{"UpdateKey", func() error {
					_, err := client.UpdateKey(ctx, "GK0123456789abcdef01234567", UpdateKeyRequest{})
					return err
				}},
				{"DeleteKey", func() error { return client.DeleteKey(ctx, "GK0123456789abcdef01234567") }},
				{"GetBucketKeyPermissions", func() error {
					_, err := client.GetBucketKeyPermissions(ctx, "b1", "GK0123456789abcdef01234567")
					return err
				}},
				{"AllowBucketKey", func() error {
					return client.AllowBucketKey(ctx, "b1", "GK0123456789abcdef01234567", BucketPermissions{Read: true})
				}},
				{"DenyBucketKey", func() error {
					return client.DenyBucketKey(ctx, "b1", "GK0123456789abcdef01234567", BucketPermissions{Read: true})
				}},
				{"GetClusterStatus", func() error { _, err := client.GetClusterStatus(ctx); return err }},
				{"GetClusterLayout", func() error { _, err := client.GetClusterLayout(ctx); return err }},
				{"UpdateClusterLayout", func() error { _, err := client.UpdateClusterLayout(ctx, LayoutUpdateRequest{}); return err }},
				{"ApplyClusterLayout", func() error { _, err := client.ApplyClusterLayout(ctx, 1); return err }},
				{"PreviewClusterLayoutChanges", func() error { _, err := client.PreviewClusterLayoutChanges(ctx); return err }},
				{"GetCurrentAdminTokenInfo", func() error { _, err := client.GetCurrentAdminTokenInfo(ctx); return err }},
			}
			for _, call := range calls {
				err := call.fn()
				if err == nil {
					t.Fatalf("%s unexpectedly succeeded", call.name)
				}
				rendered := fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err))
				if strings.Contains(rendered, tokenMarker) || strings.Contains(rendered, s3SecretMarker) {
					t.Fatalf("%s leaked credential marker: %s", call.name, rendered)
				}
			}
		})
	}
}

func TestUnknownCodeIsPrivateAndInconclusive(t *testing.T) {
	const tokenMarker = "AlphaTestMarker123"

	t.Run("HTTP client discards unknown identifier and marks inconclusive", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, `{"code":%q,"message":"reflected"}`, tokenMarker)
		}))
		defer server.Close()

		client, err := NewHTTPClient(server.URL, tokenMarker, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.ApplyClusterLayout(t.Context(), 1)
		if errors.Is(err, ErrLayoutApplyRejected) {
			t.Fatalf("ApplyClusterLayout() classified unknown code as definitive rejection: %v", err)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("error = %v, want APIError", err)
		}
		if apiErr.Code != "" || apiErr.Definitive || apiErr.Error() != "garage API returned 400 Bad Request" {
			t.Fatalf("apiErr = %#v (%q), want inconclusive 400 Bad Request without code", apiErr, apiErr.Error())
		}
		if strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), tokenMarker) {
			t.Fatalf("error leaked unknown identifier: %v", err)
		}
	})

	t.Run("CLI client discards unknown identifier and marks inconclusive", func(t *testing.T) {
		runner := &recordingRunner{result: ExecResult{
			ExitCode: 1,
			Stderr:   []byte(fmt.Sprintf("Error: %s (400): reflected\n", tokenMarker)),
		}}
		client := NewExecLayoutClient(runner, "garage")
		_, err := client.ApplyClusterLayout(t.Context(), 1)
		if errors.Is(err, ErrLayoutApplyRejected) {
			t.Fatalf("ApplyClusterLayout() classified unknown CLI code as definitive rejection: %v", err)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("error = %v, want APIError", err)
		}
		if apiErr.Code != "" || apiErr.Definitive || apiErr.Error() != "garage API returned 400 Bad Request" {
			t.Fatalf("apiErr = %#v (%q), want inconclusive 400 Bad Request without code", apiErr, apiErr.Error())
		}
		if strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), tokenMarker) {
			t.Fatalf("error leaked unknown CLI identifier: %v", err)
		}
	})
}

func TestNewHTTPClientDefaultTimeout(t *testing.T) {
	client, err := NewHTTPClient("http://localhost:3903", "test-token", nil)
	if err != nil {
		t.Fatalf("NewHTTPClient() error = %v", err)
	}
	if client.httpClient.Timeout != defaultHTTPTimeout {
		t.Fatalf("HTTP client timeout = %s, want %s", client.httpClient.Timeout, defaultHTTPTimeout)
	}

	customZero, err := NewHTTPClient("http://localhost:3903", "test-token", &http.Client{})
	if err != nil {
		t.Fatalf("NewHTTPClient(zero timeout) error = %v", err)
	}
	if customZero.httpClient.Timeout != defaultHTTPTimeout {
		t.Fatalf("custom zero timeout = %s, want %s", customZero.httpClient.Timeout, defaultHTTPTimeout)
	}

	customSet, err := NewHTTPClient("http://localhost:3903", "test-token", &http.Client{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("NewHTTPClient(custom timeout) error = %v", err)
	}
	if customSet.httpClient.Timeout != 3*time.Second {
		t.Fatalf("custom timeout = %s, want %s", customSet.httpClient.Timeout, 3*time.Second)
	}
}

func TestBucketReferenceValidation(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()

	client, err := NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatalf("NewHTTPClient() error = %v", err)
	}
	for _, reference := range []BucketReference{
		{},
		{ID: "bucket-id", GlobalAlias: "logs"},
	} {
		if _, err := client.GetBucketInfo(context.Background(), reference); err == nil {
			t.Fatalf("GetBucketInfo(%+v) error = nil, want validation error", reference)
		}
	}
}

func TestNewHTTPClientValidation(t *testing.T) {
	for _, test := range []struct {
		name     string
		endpoint string
		token    string
	}{
		{name: "missing token", endpoint: "http://localhost:3903"},
		{name: "missing scheme", endpoint: "localhost:3903", token: "token"},
		{name: "unsupported scheme", endpoint: "ftp://localhost:3903", token: "token"},
		{name: "missing host", endpoint: "http://", token: "token"},
		{name: "empty port", endpoint: "http://localhost:", token: "token"},
		{name: "zero port", endpoint: "http://localhost:0", token: "token"},
		{name: "leading zero port", endpoint: "http://localhost:03903", token: "token"},
		{name: "out of range port", endpoint: "http://localhost:99999", token: "token"},
		{name: "invalid hostname", endpoint: "http://bad_host:3903", token: "token"},
		{name: "malformed ipv6", endpoint: "https://[:::]:3903", token: "token"},
		{name: "overlong dns label", endpoint: "https://" + strings.Repeat("a", 64) + ".example.test:3903", token: "token"},
		{name: "overlong dns hostname", endpoint: "https://" + strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 63) + ":3903", token: "token"},
		{name: "percent encoding in path", endpoint: "https://garage/tenant%2Fname/", token: "token"},
		{name: "malformed percent encoding", endpoint: "https://garage/%zz", token: "token"},
		{name: "raw non-ascii path", endpoint: "https://garage/café/admin", token: "token"},
		{name: "non-canonical path character", endpoint: "https://garage/a|b/admin", token: "token"},
		{name: "embedded credentials", endpoint: "https://secret-user:secret-pass@garage.example.test:3903", token: "token"},
		{name: "query string", endpoint: "https://garage.example.test:3903?token=secret-query", token: "token"},
		{name: "empty query", endpoint: "https://garage.example.test:3903?", token: "token"},
		{name: "fragment", endpoint: "https://garage.example.test:3903#secret-frag", token: "token"},
		{name: "empty fragment", endpoint: "https://garage.example.test:3903#", token: "token"},
		{name: "control character", endpoint: "http://localhost:3903\n", token: "token"},
		{name: "trailing space", endpoint: "http://localhost:3903 ", token: "token"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewHTTPClient(test.endpoint, test.token, nil)
			if err == nil {
				t.Fatal("NewHTTPClient() error = nil, want validation error")
			}
			for _, leaked := range []string{"secret-user", "secret-pass", "secret-query", "secret-frag"} {
				if strings.Contains(err.Error(), leaked) {
					t.Fatalf("NewHTTPClient() error = %q leaked %q", err.Error(), leaked)
				}
			}
		})
	}
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"http://localhost:3903", "http://localhost:3903"},
		{"http://localhost:3903/", "http://localhost:3903"},
		{"https://garage-admin.garage.svc.cluster.local:3903", "https://garage-admin.garage.svc.cluster.local:3903"},
		{"http://127.0.0.1:3903", "http://127.0.0.1:3903"},
		{"http://[::1]:3903", "http://[::1]:3903"},
		{"https://garage.example.test/admin/", "https://garage.example.test/admin"},
		{"https://garage.example.test/@tenant/admin///", "https://garage.example.test/@tenant/admin"},
		{"https://" + strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 61) + ":3903", "https://" + strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 61) + ":3903"},
	} {
		t.Run("valid/"+tc.raw, func(t *testing.T) {
			parsed, err := ParseEndpointURL(tc.raw)
			if err != nil {
				t.Fatalf("ParseEndpointURL(%q) error = %v", tc.raw, err)
			}
			got := parsed.String()
			if got != tc.want {
				t.Fatalf("ParseEndpointURL(%q) = %q, want %q", tc.raw, got, tc.want)
			}
			reparsed, err := ParseEndpointURL(got)
			if err != nil {
				t.Fatalf("second ParseEndpointURL(%q) error = %v", got, err)
			}
			if reparsed.String() != got {
				t.Fatalf("second ParseEndpointURL(%q) = %q, want %q", got, reparsed.String(), got)
			}
			if _, err := NewHTTPClient(tc.raw, "token", nil); err != nil {
				t.Fatalf("NewHTTPClient(%q) error = %v", tc.raw, err)
			}
		})
	}
}

func TestHTTPClientRejectsUnverifiableBucketResponses(t *testing.T) {
	tests := []struct {
		name         string
		responseBody string
		call         func(context.Context, *HTTPClient) error
	}{
		{
			name:         "GetBucketInfo by ID returns empty ID",
			responseBody: `{"id":"","globalAliases":["logs"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "bucket-1"})
				return err
			},
		},
		{
			name:         "GetBucketInfo by ID returns different ID",
			responseBody: `{"id":"bucket-other","globalAliases":["logs"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "bucket-1"})
				return err
			},
		},
		{
			name:         "GetBucketInfo by ID omits globalAliases",
			responseBody: `{"id":"bucket-1","keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "bucket-1"})
				return err
			},
		},
		{
			name:         "GetBucketInfo by ID omits keys",
			responseBody: `{"id":"bucket-1","globalAliases":["logs"]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "bucket-1"})
				return err
			},
		},
		{
			name:         "GetBucketInfo by ID has incomplete key entry",
			responseBody: `{"id":"bucket-1","globalAliases":["logs"],"keys":[{"accessKeyId":"GK1"}]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "bucket-1"})
				return err
			},
		},
		{
			name:         "GetBucketInfo by alias returns empty ID",
			responseBody: `{"id":"","globalAliases":["logs"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{GlobalAlias: "logs"})
				return err
			},
		},
		{
			name:         "GetBucketInfo by alias omits requested alias",
			responseBody: `{"id":"bucket-1","globalAliases":["other"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{GlobalAlias: "logs"})
				return err
			},
		},
		{
			name:         "CreateBucket returns foreign bucket without requested alias",
			responseBody: `{"id":"foreign","globalAliases":["unrelated"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.CreateBucket(ctx, "gc-uid-1234")
				return err
			},
		},
		{
			name:         "CreateBucket omits keys",
			responseBody: `{"id":"bucket-1","globalAliases":["gc-uid-1234"]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.CreateBucket(ctx, "gc-uid-1234")
				return err
			},
		},
		{
			name:         "UpdateBucket returns different ID",
			responseBody: `{"id":"bucket-other","globalAliases":["logs"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.UpdateBucket(ctx, "bucket-1", BucketUpdate{Quotas: &BucketQuotas{}})
				return err
			},
		},
		{
			name:         "AddBucketAlias returns different ID",
			responseBody: `{"id":"bucket-other","globalAliases":["logs"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.AddBucketAlias(ctx, "bucket-1", "logs")
				return err
			},
		},
		{
			name:         "AddBucketLocalAlias returns different ID",
			responseBody: `{"id":"bucket-other","globalAliases":["logs"],"keys":[]}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.AddBucketLocalAlias(ctx, "bucket-1", "GK1", "local")
				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.responseBody)
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.call(context.Background(), client); err == nil {
				t.Fatal("expected unverifiable response error, got nil")
			}
		})
	}
}

func TestHTTPClientClassifiesBucketErrors(t *testing.T) {
	tests := []struct {
		name           string
		statusCode     int
		body           string
		call           func(context.Context, *HTTPClient) error
		wantSentinel   error
		wantDefinitive bool
	}{
		{
			name:       "GetBucketInfo NoSuchBucket",
			statusCode: http.StatusNotFound,
			body:       `{"code":"NoSuchBucket","message":"missing"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "b1"})
				return err
			},
			wantSentinel:   ErrNoSuchBucket,
			wantDefinitive: true,
		},
		{
			name:       "GetBucketInfo unstructured 404 stays unclassified",
			statusCode: http.StatusNotFound,
			body:       "proxy not found",
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.GetBucketInfo(ctx, BucketReference{ID: "b1"})
				return err
			},
			wantDefinitive: false,
		},
		{
			name:           "CreateBucket conflict",
			statusCode:     http.StatusConflict,
			body:           `{"code":"BucketAlreadyExists","message":"exists"}`,
			call:           func(ctx context.Context, c *HTTPClient) error { _, err := c.CreateBucket(ctx, "logs"); return err },
			wantSentinel:   ErrBucketAlreadyExists,
			wantDefinitive: true,
		},
		{
			name:       "AddBucketAlias already exists message",
			statusCode: http.StatusBadRequest,
			body:       `{"code":"InvalidRequest","message":"Alias logs already exists"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.AddBucketAlias(ctx, "b1", "logs")
				return err
			},
			wantSentinel:   ErrBucketAlreadyExists,
			wantDefinitive: true,
		},
		{
			name:       "AddBucketAlias InvalidBucketName",
			statusCode: http.StatusBadRequest,
			body:       `{"code":"InvalidBucketName","message":"bad name"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.AddBucketAlias(ctx, "b1", "BAD")
				return err
			},
			wantSentinel:   ErrInvalidBucketAlias,
			wantDefinitive: true,
		},
		{
			name:       "AddBucketAlias invalid bucket name message",
			statusCode: http.StatusBadRequest,
			body:       `{"code":"InvalidRequest","message":"BAD: Invalid bucket name"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.AddBucketAlias(ctx, "b1", "BAD")
				return err
			},
			wantSentinel:   ErrInvalidBucketAlias,
			wantDefinitive: true,
		},
		{
			name:       "AddBucketLocalAlias NoSuchAccessKey",
			statusCode: http.StatusNotFound,
			body:       `{"code":"NoSuchAccessKey","message":"missing key"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.AddBucketLocalAlias(ctx, "b1", "GK1", "a")
				return err
			},
			wantSentinel:   ErrNoSuchAccessKey,
			wantDefinitive: true,
		},
		{
			name:       "UpdateBucket structured 400 classifies as ErrInvalidBucketConfig",
			statusCode: http.StatusBadRequest,
			body:       `{"code":"InvalidRequest","message":"invalid CORS header"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.UpdateBucket(ctx, "b1", BucketUpdate{})
				return err
			},
			wantSentinel:   ErrInvalidBucketConfig,
			wantDefinitive: true,
		},
		{
			name:       "UpdateBucket unstructured 400 proxy error stays retryable",
			statusCode: http.StatusBadRequest,
			body:       "<html>400 Bad Request from proxy</html>",
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.UpdateBucket(ctx, "b1", BucketUpdate{})
				return err
			},
			wantDefinitive: false,
		},
		{
			name:       "UpdateBucket structured unknown 400 proxy error stays retryable",
			statusCode: http.StatusBadRequest,
			body:       `{"code":"ProxyError","message":"rejected by proxy"}`,
			call: func(ctx context.Context, c *HTTPClient) error {
				_, err := c.UpdateBucket(ctx, "b1", BucketUpdate{})
				return err
			},
			wantDefinitive: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			gotErr := tc.call(context.Background(), client)
			if gotErr == nil {
				t.Fatal("expected error, got nil")
			}
			if tc.wantSentinel != nil {
				if !errors.Is(gotErr, tc.wantSentinel) {
					t.Fatalf("err = %v, want %v", gotErr, tc.wantSentinel)
				}
			} else {
				for _, sentinel := range []error{ErrNoSuchBucket, ErrNoSuchAccessKey, ErrBucketAlreadyExists, ErrInvalidBucketAlias, ErrInvalidBucketConfig} {
					if errors.Is(gotErr, sentinel) {
						t.Fatalf("err = %v unexpectedly matched %v", gotErr, sentinel)
					}
				}
			}
			var apiErr *APIError
			if !errors.As(gotErr, &apiErr) || apiErr.Definitive != tc.wantDefinitive {
				t.Fatalf("apiErr = %#v, want Definitive=%v", apiErr, tc.wantDefinitive)
			}
		})
	}
}

func TestHTTPClientRejectsOversizedResponses(t *testing.T) {
	exactBody := `{"id":"bucket-1","globalAliases":["logs"],"keys":[]}`
	exactLen := int64(len(exactBody))

	t.Run("accepts exact limit and rejects limit plus one", func(t *testing.T) {
		var body string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		}))
		defer server.Close()

		client, err := NewHTTPClient(server.URL, "test-token", nil)
		if err != nil {
			t.Fatal(err)
		}
		client.maxResponseBytes = exactLen

		body = exactBody
		got, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "bucket-1"})
		if err != nil || got.ID != "bucket-1" {
			t.Fatalf("exact limit GetBucketInfo() = %+v, %v", got, err)
		}

		body = exactBody + " "
		if _, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "bucket-1"}); !errors.Is(err, ErrResponseTooLarge) {
			t.Fatalf("limit+1 GetBucketInfo() error = %v, want %v", err, ErrResponseTooLarge)
		}
	})

	t.Run("rejects default response limit plus one", func(t *testing.T) {
		prefix := `{"id":"bucket-1","globalAliases":["`
		suffix := `"],"keys":[]}`
		padLen := maxAPIResponseBodyLength - len(prefix) - len(suffix) + 1
		oversized := prefix + strings.Repeat("a", padLen) + suffix

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, oversized)
		}))
		defer server.Close()

		client, err := NewHTTPClient(server.URL, "test-token", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "bucket-1"}); !errors.Is(err, ErrResponseTooLarge) {
			t.Fatalf("default limit+1 GetBucketInfo() error = %v, want %v", err, ErrResponseTooLarge)
		}
	})
}

func TestBucketLifecycleRuleJSONValidation(t *testing.T) {
	t.Run("empty filter omitted on marshal", func(t *testing.T) {
		days := int64(5)
		raw, err := json.Marshal(BucketLifecycleRule{
			Enabled:    true,
			Filter:     &BucketLifecycleFilter{},
			Expiration: &BucketLifecycleExpiration{Days: &days},
		})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(raw), `{"Status":"Enabled","Expiration":{"Days":5}}`; got != want {
			t.Fatalf("Marshal() = %s, want %s", got, want)
		}
	})

	t.Run("decodes 64-bit and negative external provider values", func(t *testing.T) {
		raw := `{"Status":"Disabled","Filter":{"And":{"ObjectSizeGreaterThan":-2,"ObjectSizeLessThan":-1}},"Expiration":{"Days":-1},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":-1}}`
		var rule BucketLifecycleRule
		if err := json.Unmarshal([]byte(raw), &rule); err != nil {
			t.Fatalf("Unmarshal(negative) error = %v", err)
		}
		if rule.Enabled ||
			rule.Filter == nil || rule.Filter.ObjectSizeGreaterThan == nil || *rule.Filter.ObjectSizeGreaterThan != -2 ||
			rule.Filter.ObjectSizeLessThan == nil || *rule.Filter.ObjectSizeLessThan != -1 ||
			rule.Expiration == nil || rule.Expiration.Days == nil || *rule.Expiration.Days != -1 ||
			rule.AbortIncompleteMultipartUpload == nil || rule.AbortIncompleteMultipartUpload.DaysAfterInitiation != -1 {
			t.Fatalf("negative rule = %+v", rule)
		}

		largeRaw := `{"Status":"Disabled","Expiration":{"Days":2147483648},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":2147483649}}`
		var largeRule BucketLifecycleRule
		if err := json.Unmarshal([]byte(largeRaw), &largeRule); err != nil {
			t.Fatalf("Unmarshal(large) error = %v", err)
		}
		if largeRule.Enabled ||
			largeRule.Expiration == nil || largeRule.Expiration.Days == nil || *largeRule.Expiration.Days != 2147483648 ||
			largeRule.AbortIncompleteMultipartUpload == nil || largeRule.AbortIncompleteMultipartUpload.DaysAfterInitiation != 2147483649 {
			t.Fatalf("large rule = %+v", largeRule)
		}
	})

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "invalid status", raw: `{"Status":"Maybe"}`},
		{name: "mixed And and direct condition", raw: `{"Status":"Enabled","Filter":{"Prefix":"a/","And":{"Prefix":"b/"}}}`},
		{name: "nested And", raw: `{"Status":"Enabled","Filter":{"And":{"And":{"Prefix":"a/"}}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rule BucketLifecycleRule
			if err := json.Unmarshal([]byte(tc.raw), &rule); err == nil {
				t.Fatalf("Unmarshal(%s) succeeded with %+v, want error", tc.raw, rule)
			}
		})
	}
}

func TestHTTPClientObserver(t *testing.T) {
	var mode string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch mode {
		case "ok":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"id":"b1","globalAliases":["a"],"keys":[]}`)
		case "not_found":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"NoSuchBucket","message":"missing"}`)
		case "auth_error":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"code":"AccessDenied","message":"denied"}`)
		case "redirect":
			w.Header().Set("Location", "https://example.invalid")
			w.WriteHeader(http.StatusFound)
		case "decode_error":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{invalid`)
		case "read_error":
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"partial":`)
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
		}
	}))
	defer server.Close()

	var observations []RequestObservation
	client, err := NewHTTPClient(server.URL, "test-token", nil, WithRequestObserver(func(obs RequestObservation) {
		observations = append(observations, obs)
	}))
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		mode    string
		outcome RequestOutcome
		wantErr bool
	}{
		{mode: "ok", outcome: OutcomeOK},
		{mode: "not_found", outcome: OutcomeNotFound, wantErr: true},
		{mode: "auth_error", outcome: OutcomeAuthError, wantErr: true},
		{mode: "redirect", outcome: OutcomeUnexpectedStatus, wantErr: true},
		{mode: "decode_error", outcome: OutcomeDecodeError, wantErr: true},
		{mode: "read_error", outcome: OutcomeTransportError, wantErr: true},
	} {
		mode = tc.mode
		_, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "b1"})
		if (err != nil) != tc.wantErr {
			t.Fatalf("mode %s error = %v, wantErr = %v", tc.mode, err, tc.wantErr)
		}
		got := observations[len(observations)-1]
		if got.Operation != "GetBucketInfo" || got.Outcome != tc.outcome || got.Duration < 0 {
			t.Fatalf("mode %s observation = %+v, want outcome=%s", tc.mode, got, tc.outcome)
		}
	}

	server.Close()
	if _, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "b1"}); err == nil {
		t.Fatal("expected transport error")
	}
	last := observations[len(observations)-1]
	if last.Operation != "GetBucketInfo" || last.Outcome != OutcomeTransportError {
		t.Fatalf("closed server observation = %+v", last)
	}
}

func TestGetBucketInfoDecodesUsageCounters(t *testing.T) {
	t.Run("present counters", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"id":"b1","globalAliases":["a"],"bytes":1234,"objects":5,"unfinishedMultipartUploadBytes":678,"quotas":{"maxSize":4096,"maxObjects":10},"keys":[]}`)
		}))
		defer server.Close()

		client, err := NewHTTPClient(server.URL, "test-token", nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "b1"})
		if err != nil {
			t.Fatal(err)
		}
		if got.Bytes == nil || *got.Bytes != 1234 ||
			got.Objects == nil || *got.Objects != 5 ||
			got.UnfinishedMultipartUploadBytes == nil || *got.UnfinishedMultipartUploadBytes != 678 ||
			got.Quotas.MaxSize == nil || *got.Quotas.MaxSize != 4096 ||
			got.Quotas.MaxObjects == nil || *got.Quotas.MaxObjects != 10 {
			t.Fatalf("bucket = %+v", got)
		}
	})

	t.Run("negative counters decode without breaking bucket reads", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"id":"b1","globalAliases":["a"],"bytes":-1,"objects":-2,"unfinishedMultipartUploadBytes":-3,"keys":[]}`)
		}))
		defer server.Close()

		client, err := NewHTTPClient(server.URL, "test-token", nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "b1"})
		if err != nil {
			t.Fatal(err)
		}
		if got.Bytes == nil || *got.Bytes != -1 ||
			got.Objects == nil || *got.Objects != -2 ||
			got.UnfinishedMultipartUploadBytes == nil || *got.UnfinishedMultipartUploadBytes != -3 {
			t.Fatalf("bucket = %+v", got)
		}
	})

	t.Run("omitted counters stay nil", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"id":"b1","globalAliases":["a"],"keys":[]}`)
		}))
		defer server.Close()

		client, err := NewHTTPClient(server.URL, "test-token", nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := client.GetBucketInfo(t.Context(), BucketReference{ID: "b1"})
		if err != nil {
			t.Fatal(err)
		}
		if got.Bytes != nil || got.Objects != nil || got.UnfinishedMultipartUploadBytes != nil {
			t.Fatalf("expected nil usage pointers, got %+v", got)
		}
	})
}
