package garage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const layoutNodeID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

const layoutResponseJSON = `{
  "version": 4,
  "roles": [{"id":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","zone":"dc1","tags":["fast"],"capacity":1073741824}],
  "parameters": {"zoneRedundancy":"maximum"},
  "partitionSize": 1048576,
  "stagedRoleChanges": [
    {"id":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","zone":"dc1","tags":[],"capacity":0},
    {"id":"abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789","remove":true}
  ],
  "stagedParameters": {"zoneRedundancy":{"atLeast":2}}
}`

func TestHTTPLayoutClientUsesGarageV2Shape(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/GetClusterStatus":
			if r.Method != http.MethodGet {
				t.Errorf("GetClusterStatus method = %s", r.Method)
			}
			_, _ = io.WriteString(w, `{"layoutVersion":0,"nodes":[{"id":"`+layoutNodeID+`","isUp":true,"role":null,"draining":false},{"id":"peer","isUp":true}]}`)
		case "/v2/GetClusterLayout":
			if r.Method != http.MethodGet {
				t.Errorf("GetClusterLayout method = %s", r.Method)
			}
			_, _ = io.WriteString(w, layoutResponseJSON)
		case "/v2/PreviewClusterLayoutChanges":
			if r.Method != http.MethodPost {
				t.Errorf("Preview method = %s", r.Method)
			}
			_, _ = io.WriteString(w, `{"error":"not enough storage nodes"}`)
		case "/v2/UpdateClusterLayout":
			if r.Method != http.MethodPost {
				t.Errorf("Update method = %s", r.Method)
			}
			var request LayoutUpdateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode update request: %v", err)
			}
			want := LayoutUpdateRequest{
				Roles: []LayoutRoleChange{
					{ID: layoutNodeID, Zone: "dc1", Tags: []string{}, Capacity: uint64Ptr(0)},
					{ID: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789", Remove: true},
				},
			}
			if !reflect.DeepEqual(request, want) {
				t.Errorf("update request = %#v, want %#v", request, want)
			}
			_, _ = io.WriteString(w, layoutResponseJSON)
		case "/v2/ApplyClusterLayout":
			if r.Method != http.MethodPost {
				t.Errorf("Apply method = %s", r.Method)
			}
			var request struct {
				Version int64 `json:"version"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode apply request: %v", err)
			}
			if request.Version != 5 {
				t.Errorf("apply version = %d, want 5", request.Version)
			}
			_, _ = io.WriteString(w, `{"message":[],"layout":`+layoutResponseJSON+`}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	status, err := client.GetClusterStatus(context.Background())
	if err != nil || status.LayoutVersion != 0 || len(status.Nodes) != 2 || status.Nodes[0].Role != nil {
		t.Fatalf("GetClusterStatus() = %#v, %v", status, err)
	}
	layout, err := client.GetClusterLayout(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if string(layout.Parameters.ZoneRedundancy) != `"maximum"` || string(layout.StagedParameters.ZoneRedundancy) != `{"atLeast":2}` {
		t.Fatalf("layout parameters were not preserved: %#v", layout)
	}
	if len(layout.StagedRoleChanges) != 2 || !layout.StagedRoleChanges[1].Remove || layout.StagedRoleChanges[0].Capacity == nil || *layout.StagedRoleChanges[0].Capacity != 0 {
		t.Fatalf("staged role changes = %#v", layout.StagedRoleChanges)
	}
	preview, err := client.PreviewClusterLayoutChanges(context.Background())
	if err != nil || preview.Error != "not enough storage nodes" || preview.NewLayout != nil {
		t.Fatalf("preview = %#v, %v", preview, err)
	}
	assignChange := LayoutRoleChange{ID: layoutNodeID, Zone: "dc1", Tags: []string{}, Capacity: uint64Ptr(0)}
	if _, err := client.UpdateClusterLayout(context.Background(), LayoutUpdateRequest{
		Roles: []LayoutRoleChange{
			assignChange,
			RemovalChange("abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	result, err := client.ApplyClusterLayout(context.Background(), 5)
	if err != nil || result.Layout.Version != 4 {
		t.Fatalf("apply = %#v, %v", result, err)
	}
}

func TestHTTPLayoutClientPreviewSuccessVariant(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"message":["ok"],"newLayout":`+layoutResponseJSON+`}`)
	}))
	defer server.Close()
	client, err := NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := client.PreviewClusterLayoutChanges(context.Background())
	if err != nil || preview.Error != "" || preview.NewLayout == nil || !reflect.DeepEqual(preview.Message, []string{"ok"}) {
		t.Fatalf("preview = %#v, %v", preview, err)
	}
}

func TestHTTPLayoutMutationsRejectRedirects(t *testing.T) {
	for _, statusCode := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for _, mutation := range []struct {
			name string
			call func(*HTTPClient) error
		}{
			{name: "stage", call: func(client *HTTPClient) error {
				_, err := client.UpdateClusterLayout(context.Background(), LayoutUpdateRequest{Roles: []LayoutRoleChange{{ID: layoutNodeID, Zone: "dc1", Tags: []string{}}}})
				return err
			}},
			{name: "apply", call: func(client *HTTPClient) error {
				_, err := client.ApplyClusterLayout(context.Background(), 1)
				return err
			}},
		} {
			t.Run(fmt.Sprintf("%d/%s", statusCode, mutation.name), func(t *testing.T) {
				var destinationCalls, sourceMutationCalls int
				destination := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
					destinationCalls++
				}))
				defer destination.Close()
				source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/v2/UpdateClusterLayout", "/v2/ApplyClusterLayout":
						sourceMutationCalls++
						http.Redirect(w, r, destination.URL, statusCode)
					default:
						http.NotFound(w, r)
					}
				}))
				defer source.Close()
				client, err := NewHTTPClient(source.URL, "test-token", nil)
				if err != nil {
					t.Fatal(err)
				}
				err = mutation.call(client)
				var apiErr *APIError
				if !errors.As(err, &apiErr) || apiErr.StatusCode != statusCode {
					t.Fatalf("mutation error = %#v, want redirect status %d", err, statusCode)
				}
				if sourceMutationCalls != 1 || destinationCalls != 0 {
					t.Fatalf("mutation calls = source %d/destination %d", sourceMutationCalls, destinationCalls)
				}
			})
		}
	}
}

func TestHTTPLayoutClientReturnsStructuredGarageError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"code":"InvalidRequest","message":"invalid role"}`)
	}))
	defer server.Close()
	client, err := NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.GetClusterLayout(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "InvalidRequest" || apiErr.StatusCode != http.StatusBadRequest || !apiErr.Definitive {
		t.Fatalf("error = %#v, want InvalidRequest APIError", err)
	}
	if strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), "invalid role") {
		t.Fatalf("error leaked raw message: %v", err)
	}
}

type recordingRunner struct {
	result ExecResult
	err    error
	args   []string
	stdin  []byte
}

func (r *recordingRunner) Run(_ context.Context, args []string, input io.Reader) (ExecResult, error) {
	r.args = append([]string{}, args...)
	r.stdin, _ = io.ReadAll(input)
	return r.result, r.err
}

func TestExecLayoutClientUsesJSONAPIOnStdin(t *testing.T) {
	runner := &recordingRunner{result: ExecResult{Stdout: []byte(`{"layoutVersion":1,"nodes":[]}`), Stderr: []byte("trace output")}}
	client := NewExecLayoutClient(runner, "garage", "--config", "/etc/garage.toml")
	status, err := client.GetClusterStatus(context.Background())
	if err != nil || status.LayoutVersion != 1 {
		t.Fatalf("status = %#v, %v", status, err)
	}
	if !reflect.DeepEqual(runner.args, []string{"garage", "--config", "/etc/garage.toml", "json-api", "GetClusterStatus", "-"}) {
		t.Fatalf("args = %#v", runner.args)
	}
	if string(runner.stdin) != `null` {
		t.Fatalf("stdin = %q, want null", runner.stdin)
	}

	runner.result.Stdout = []byte(layoutResponseJSON)
	if _, err := client.UpdateClusterLayout(context.Background(), LayoutUpdateRequest{
		Roles: []LayoutRoleChange{{ID: layoutNodeID, Zone: "dc1", Tags: []string{}, Capacity: uint64Ptr(0)}},
	}); err != nil {
		t.Fatalf("UpdateClusterLayout() error = %v", err)
	}
	if !strings.Contains(string(runner.stdin), `"roles"`) || !strings.Contains(string(runner.stdin), `"tags":[]`) || !strings.Contains(string(runner.stdin), `"capacity":0`) {
		t.Fatalf("update stdin = %s", runner.stdin)
	}
}

func TestExecLayoutClientParsesCLIAPIError(t *testing.T) {
	runner := &recordingRunner{result: ExecResult{
		ExitCode: 1,
		Stderr:   []byte("2026-12-06T00:00:00Z tracing\nError: InvalidRequest (400): first line\nsecond line\n"),
	}}
	client := NewExecLayoutClient(runner, "garage")
	_, err := client.GetClusterStatus(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want APIError", err)
	}
	if apiErr.Code != "InvalidRequest" || apiErr.StatusCode != http.StatusBadRequest || !apiErr.Definitive {
		t.Fatalf("API error = %#v", apiErr)
	}
	if strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), "first line") {
		t.Fatalf("API error leaked CLI stderr: %v", err)
	}
}

func TestExecLayoutClientPreservesMalformedAndLostExecErrors(t *testing.T) {
	for _, test := range []struct {
		name   string
		runner recordingRunner
	}{
		{name: "malformed stderr", runner: recordingRunner{result: ExecResult{ExitCode: 1, Stderr: []byte("not a Garage diagnostic")}}},
		{name: "lost stream", runner: recordingRunner{err: errors.New("stream closed")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := NewExecLayoutClient(&test.runner, "garage")
			_, err := client.GetClusterStatus(context.Background())
			if err == nil {
				t.Fatal("GetClusterStatus() unexpectedly succeeded")
			}
			if test.name == "malformed stderr" {
				var apiErr *APIError
				if !errors.As(err, &apiErr) || apiErr.Code != "" || apiErr.Definitive {
					t.Fatalf("error = %#v, want redacted APIError", err)
				}
				if strings.Contains(fmt.Sprintf("%v %#v %s", err, err, ErrorDetail(err)), "not a Garage diagnostic") {
					t.Fatalf("error leaked raw stderr: %v", err)
				}
			}
		})
	}
}

func TestExecLayoutClientAdminTokenJSONShapes(t *testing.T) {
	runner := &recordingRunner{result: ExecResult{Stdout: []byte(`{"id":"token-id","scope":["ListBuckets"],"expired":false}`)}}
	client := NewExecLayoutClient(runner, "garage")
	info, err := client.GetAdminTokenInfo(context.Background(), "token-id")
	if err != nil || info.ID == nil || *info.ID != "token-id" {
		t.Fatalf("GetAdminTokenInfo() = %#v, %v", info, err)
	}
	if string(runner.stdin) != `{"id":"token-id"}` {
		t.Fatalf("GetAdminTokenInfo() stdin = %s", runner.stdin)
	}
	runner.result.Stdout = []byte(`{"secretToken":"token-id.secret","id":"token-id","scope":["ListBuckets"],"expired":false}`)
	created, err := client.CreateAdminToken(context.Background(), "owner", []string{"ListBuckets"})
	if err != nil || created.SecretToken != "token-id.secret" {
		t.Fatalf("CreateAdminToken() = %#v, %v", created, err)
	}
	if string(runner.stdin) != `{"name":"owner","scope":["ListBuckets"]}` {
		t.Fatalf("CreateAdminToken() stdin = %s", runner.stdin)
	}
	runner.result.Stdout = []byte(`[{"id":"token-id","name":"owner","scope":["GetBucketInfo"],"expired":false}]`)
	tokens, err := client.ListAdminTokens(context.Background())
	if err != nil || len(tokens) != 1 || tokens[0].ID == nil || *tokens[0].ID != "token-id" || tokens[0].Name != "owner" {
		t.Fatalf("ListAdminTokens() = %#v, %v", tokens, err)
	}
	if string(runner.stdin) != "null" {
		t.Fatalf("ListAdminTokens() stdin = %s", runner.stdin)
	}
}

func TestExactStagingMatchesSingleNodeChange(t *testing.T) {
	t.Parallel()

	otherNodeID := strings.Repeat("b", 64)
	expected := LayoutRoleChange{ID: layoutNodeID, Zone: "dc1", Tags: []string{"fast"}, Capacity: uint64Ptr(100)}
	if !(ClusterLayout{StagedRoleChanges: []LayoutRoleChange{expected}}).StagedExactly(expected) {
		t.Fatal("StagedExactly() rejected matching single-node change")
	}
	for _, actual := range [][]LayoutRoleChange{
		{expected, {ID: otherNodeID, Remove: true}},
		{{ID: expected.ID, Zone: "other", Tags: expected.Tags, Capacity: expected.Capacity}},
	} {
		if (ClusterLayout{StagedRoleChanges: actual}).StagedExactly(expected) {
			t.Fatalf("StagedExactly() accepted %#v", actual)
		}
	}
}

func TestRestoreStagingUsesRemovalForUncommittedInitialAssignment(t *testing.T) {
	t.Parallel()

	change := LayoutRoleChange{ID: layoutNodeID, Zone: "dc1", Tags: []string{}, Capacity: uint64Ptr(1024)}
	uncommitted := ClusterLayout{Version: 0, StagedRoleChanges: []LayoutRoleChange{change}}
	restore, err := uncommitted.RestoreStaging(0, change)
	if err != nil {
		t.Fatal(err)
	}
	if !restore.Remove || restore.ID != layoutNodeID {
		t.Fatalf("restore = %#v, want removal for %q", restore, layoutNodeID)
	}

	previous := LayoutRole{ID: layoutNodeID, Zone: "dc0", Tags: []string{"old"}, Capacity: uint64Ptr(512)}
	committed := ClusterLayout{Version: 1, Roles: []LayoutRole{previous}, StagedRoleChanges: []LayoutRoleChange{change}}
	restore, err = committed.RestoreStaging(1, change)
	if err != nil {
		t.Fatal(err)
	}
	want := LayoutRoleChange{ID: layoutNodeID, Zone: "dc0", Tags: []string{"old"}, Capacity: uint64Ptr(512)}
	if !reflect.DeepEqual(restore, want) {
		t.Fatalf("restore = %#v, want %#v", restore, want)
	}
}

func TestLayoutClientsRejectIncompleteResponses(t *testing.T) {
	t.Parallel()

	layoutCases := []struct {
		name      string
		body      string
		wantError bool
	}{
		{name: "null", body: `null`, wantError: true},
		{name: "missing roles and staging", body: `{"version":1}`, wantError: true},
		{name: "missing version", body: `{"roles":[],"stagedRoleChanges":[]}`, wantError: true},
		{name: "missing stagedRoleChanges", body: `{"version":0,"roles":[]}`, wantError: true},
		{name: "complete empty layout", body: `{"version":0,"roles":[],"stagedRoleChanges":[]}`, wantError: false},
		{name: "complete initialized layout", body: layoutResponseJSON, wantError: false},
	}
	for _, tc := range layoutCases {
		t.Run("layout/"+tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			httpClient, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			_, httpErr := httpClient.GetClusterLayout(context.Background())
			if (httpErr != nil) != tc.wantError {
				t.Fatalf("HTTP GetClusterLayout() error = %v, wantError = %v", httpErr, tc.wantError)
			}
			execClient := NewExecLayoutClient(&recordingRunner{result: ExecResult{Stdout: []byte(tc.body)}}, "garage")
			_, execErr := execClient.GetClusterLayout(context.Background())
			if (execErr != nil) != tc.wantError {
				t.Fatalf("Exec GetClusterLayout() error = %v, wantError = %v", execErr, tc.wantError)
			}
		})
	}

	statusCases := []struct {
		name      string
		body      string
		wantError bool
	}{
		{name: "null", body: `null`, wantError: true},
		{name: "missing nodes", body: `{"layoutVersion":0}`, wantError: true},
		{name: "missing layoutVersion", body: `{"nodes":[]}`, wantError: true},
		{name: "complete status", body: `{"layoutVersion":0,"nodes":[]}`, wantError: false},
	}
	for _, tc := range statusCases {
		t.Run("status/"+tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			httpClient, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			_, httpErr := httpClient.GetClusterStatus(context.Background())
			if (httpErr != nil) != tc.wantError {
				t.Fatalf("HTTP GetClusterStatus() error = %v, wantError = %v", httpErr, tc.wantError)
			}
			execClient := NewExecLayoutClient(&recordingRunner{result: ExecResult{Stdout: []byte(tc.body)}}, "garage")
			_, execErr := execClient.GetClusterStatus(context.Background())
			if (execErr != nil) != tc.wantError {
				t.Fatalf("Exec GetClusterStatus() error = %v, wantError = %v", execErr, tc.wantError)
			}
		})
	}
}

func uint64Ptr(value uint64) *uint64 {
	return &value
}

var (
	_ LayoutClient = (*HTTPClient)(nil)
	_ LayoutClient = (*ExecLayoutClient)(nil)
)

func TestRevokeAdminTokenRequiresMatchingOwnershipOrConfirmedAbsence(t *testing.T) {
	for _, tt := range []struct {
		name   string
		result ExecResult
		absent bool
	}{
		{"wrong owner", ExecResult{Stdout: []byte(`{"id":"id","name":"foreign"}`)}, false},
		{"wrong ID", ExecResult{Stdout: []byte(`{"id":"other","name":"owner"}`)}, false},
		{"unrelated failure", ExecResult{ExitCode: 1, Stderr: []byte("Error: NotFound (404): unknown endpoint")}, false},
		{"already revoked", ExecResult{ExitCode: 1, Stderr: []byte("Error: NoSuchAdminToken (404): missing")}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner := &recordingRunner{result: tt.result}
			err := NewExecLayoutClient(runner, "garage").RevokeAdminToken(t.Context(), "id", "owner")
			if (err == nil) != tt.absent || runner.args[2] != "GetAdminTokenInfo" {
				t.Fatalf("args = %v, err = %v", runner.args, err)
			}
		})
	}
}

type tokenRunner func(context.Context, []string, io.Reader) (ExecResult, error)

func (run tokenRunner) Run(ctx context.Context, args []string, input io.Reader) (ExecResult, error) {
	return run(ctx, args, input)
}

func TestRevokeAdminTokenDelete(t *testing.T) {
	execErr := errors.New("exec failed")
	for _, tt := range []struct {
		name        string
		result      ExecResult
		execErr     error
		wantFailure bool
	}{
		{"success", ExecResult{Stdout: []byte("null")}, nil, false},
		{"concurrent deletion", ExecResult{ExitCode: 1, Stderr: []byte("Error: NoSuchAdminToken (404): missing")}, nil, false},
		{"API failure", ExecResult{ExitCode: 1, Stderr: []byte("Error: InternalError (500): failed")}, nil, true},
		{"exec failure", ExecResult{}, execErr, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			runner := tokenRunner(func(_ context.Context, args []string, input io.Reader) (ExecResult, error) {
				payload, err := io.ReadAll(input)
				if err != nil || string(payload) != `{"id":"id"}` {
					t.Fatalf("payload: %s, %v", payload, err)
				}
				calls++
				endpoint := "GetAdminTokenInfo"
				if calls == 2 {
					endpoint = "DeleteAdminToken"
				}
				if !reflect.DeepEqual(args, []string{"garage", "json-api", endpoint, "-"}) {
					t.Fatalf("args: %v", args)
				}
				if calls == 1 {
					return ExecResult{Stdout: []byte(`{"id":"id","name":"owner"}`)}, nil
				}
				return tt.result, tt.execErr
			})
			err := NewExecLayoutClient(runner, "garage").RevokeAdminToken(t.Context(), "id", "owner")
			if calls != 2 || (err != nil) != tt.wantFailure {
				t.Fatalf("calls = %d, err = %v", calls, err)
			}
			if tt.execErr != nil && !errors.Is(err, tt.execErr) {
				t.Fatal(err)
			}
			var apiErr *APIError
			if tt.wantFailure && tt.execErr == nil && (!errors.As(err, &apiErr) || apiErr.StatusCode != 500) {
				t.Fatal(err)
			}
		})
	}
}

func TestRevokeAdminTokenRequiresIdentityBeforeExec(t *testing.T) {
	for _, args := range [][2]string{{"", "owner"}, {"id", ""}} {
		runner := &recordingRunner{}
		err := NewExecLayoutClient(runner, "garage").RevokeAdminToken(t.Context(), args[0], args[1])
		if err == nil || runner.args != nil {
			t.Fatalf("args: %v, err: %v", runner.args, err)
		}
	}
}

func TestLayoutClientClassifiesSemanticErrors(t *testing.T) {
	t.Parallel()

	t.Run("HTTP UpdateClusterLayout and ApplyClusterLayout", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			statusCode   int
			body         string
			call         func(context.Context, *HTTPClient) error
			wantSentinel error
		}{
			{
				name:       "structured invalid layout",
				statusCode: http.StatusBadRequest,
				body:       `{"code":"InvalidRequest","message":"bad zone"}`,
				call: func(ctx context.Context, c *HTTPClient) error {
					_, err := c.UpdateClusterLayout(ctx, LayoutUpdateRequest{})
					return err
				},
				wantSentinel: ErrInvalidLayout,
			},
			{
				name:       "unstructured 400 on UpdateClusterLayout is not ErrInvalidLayout",
				statusCode: http.StatusBadRequest,
				body:       "proxy bad request",
				call: func(ctx context.Context, c *HTTPClient) error {
					_, err := c.UpdateClusterLayout(ctx, LayoutUpdateRequest{})
					return err
				},
			},
			{
				name:       "structured 500 on ApplyClusterLayout is ErrLayoutApplyRejected",
				statusCode: http.StatusInternalServerError,
				body:       `{"code":"InternalError","message":"placement failed"}`,
				call: func(ctx context.Context, c *HTTPClient) error {
					_, err := c.ApplyClusterLayout(ctx, 2)
					return err
				},
				wantSentinel: ErrLayoutApplyRejected,
			},
			{
				name:       "unstructured 400 proxy error on ApplyClusterLayout is not ErrLayoutApplyRejected",
				statusCode: http.StatusBadRequest,
				body:       "proxy bad request",
				call: func(ctx context.Context, c *HTTPClient) error {
					_, err := c.ApplyClusterLayout(ctx, 2)
					return err
				},
			},
			{
				name:       "504 gateway timeout on ApplyClusterLayout is not ErrLayoutApplyRejected",
				statusCode: http.StatusGatewayTimeout,
				body:       "upstream timeout",
				call: func(ctx context.Context, c *HTTPClient) error {
					_, err := c.ApplyClusterLayout(ctx, 2)
					return err
				},
			},
		} {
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
				} else if errors.Is(gotErr, ErrInvalidLayout) || errors.Is(gotErr, ErrLayoutApplyRejected) {
					t.Fatalf("err = %v unexpectedly classified as terminal", gotErr)
				}
			})
		}
	})

	t.Run("Exec GetAdminTokenInfo and UpdateClusterLayout", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			stderr       string
			call         func(context.Context, *ExecLayoutClient) error
			wantSentinel error
		}{
			{
				name:   "missing admin token",
				stderr: "Error: NoSuchAdminToken (404): missing",
				call: func(ctx context.Context, c *ExecLayoutClient) error {
					_, err := c.GetAdminTokenInfo(ctx, "tok-1")
					return err
				},
				wantSentinel: ErrNoSuchAdminToken,
			},
			{
				name:   "invalid admin token lookup",
				stderr: "Error: InvalidRequest (400): bad token id",
				call: func(ctx context.Context, c *ExecLayoutClient) error {
					_, err := c.GetAdminTokenInfo(ctx, "bad")
					return err
				},
				wantSentinel: ErrInvalidAdminToken,
			},
			{
				name:   "unrelated 400 code is not ErrInvalidAdminToken",
				stderr: "Error: ProxyError (400): rejected by proxy",
				call: func(ctx context.Context, c *ExecLayoutClient) error {
					_, err := c.GetAdminTokenInfo(ctx, "tok-1")
					return err
				},
			},
			{
				name:   "unrelated 404 is not ErrNoSuchAdminToken",
				stderr: "Error: NotFound (404): unknown endpoint",
				call: func(ctx context.Context, c *ExecLayoutClient) error {
					_, err := c.GetAdminTokenInfo(ctx, "tok-1")
					return err
				},
			},
			{
				name:   "invalid layout over CLI",
				stderr: "Error: InvalidRequest (400): bad role",
				call: func(ctx context.Context, c *ExecLayoutClient) error {
					_, err := c.UpdateClusterLayout(ctx, LayoutUpdateRequest{})
					return err
				},
				wantSentinel: ErrInvalidLayout,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				client := NewExecLayoutClient(&recordingRunner{result: ExecResult{ExitCode: 1, Stderr: []byte(tc.stderr)}}, "garage")
				gotErr := tc.call(context.Background(), client)
				if gotErr == nil {
					t.Fatal("expected error, got nil")
				}
				if tc.wantSentinel != nil {
					if !errors.Is(gotErr, tc.wantSentinel) {
						t.Fatalf("err = %v, want %v", gotErr, tc.wantSentinel)
					}
				} else if errors.Is(gotErr, ErrNoSuchAdminToken) || errors.Is(gotErr, ErrInvalidAdminToken) || errors.Is(gotErr, ErrInvalidLayout) {
					t.Fatalf("err = %v unexpectedly classified", gotErr)
				}
			})
		}
	})
}

func TestHTTPClientGetCurrentAdminTokenInfo(t *testing.T) {
	tests := []struct {
		name         string
		statusCode   int
		body         string
		wantName     string
		wantScopes   []string
		wantErr      bool
		wantSentinel error
	}{
		{
			name:       "scoped dynamic token",
			statusCode: http.StatusOK,
			body:       `{"id":"tok-1","name":"controller","expired":false,"scope":["ListBuckets","GetBucketInfo"]}`,
			wantName:   "controller",
			wantScopes: []string{"ListBuckets", "GetBucketInfo"},
		},
		{
			name:       "static daemon admin token",
			statusCode: http.StatusOK,
			body:       `{"id":null,"name":"admin_token (from daemon configuration)","expired":false,"scope":["*"]}`,
			wantName:   "admin_token (from daemon configuration)",
			wantScopes: []string{"*"},
		},
		{
			name:       "incomplete response missing scope",
			statusCode: http.StatusOK,
			body:       `{"name":"controller","expired":false}`,
			wantErr:    true,
		},
		{
			name:       "incomplete response missing expired",
			statusCode: http.StatusOK,
			body:       `{"scope":["*"]}`,
			wantErr:    true,
		},
		{
			name:       "incomplete response null expired",
			statusCode: http.StatusOK,
			body:       `{"expired":null,"scope":["*"]}`,
			wantErr:    true,
		},
		{
			name:         "Garage 403 AccessDenied classifies as ErrAdminTokenRejected",
			statusCode:   http.StatusForbidden,
			body:         `{"code":"AccessDenied","message":"Invalid bearer token"}`,
			wantErr:      true,
			wantSentinel: ErrAdminTokenRejected,
		},
		{
			name:       "structured proxy 403 stays unclassified",
			statusCode: http.StatusForbidden,
			body:       `{"code":"IP_NOT_ALLOWED","message":"blocked by proxy"}`,
			wantErr:    true,
		},
		{
			name:       "unstructured proxy 401 stays unclassified",
			statusCode: http.StatusUnauthorized,
			body:       "proxy auth required",
			wantErr:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.RequestURI() != "/v2/GetCurrentAdminTokenInfo" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.RequestURI())
				}
				w.WriteHeader(tc.statusCode)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()

			client, err := NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			info, err := client.GetCurrentAdminTokenInfo(t.Context())
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tc.wantSentinel != nil {
					if !errors.Is(err, tc.wantSentinel) {
						t.Fatalf("error = %v, want %v", err, tc.wantSentinel)
					}
				} else if errors.Is(err, ErrAdminTokenRejected) {
					t.Fatalf("error = %v unexpectedly classified as %v", err, ErrAdminTokenRejected)
				}
				return
			}
			if err != nil {
				t.Fatalf("GetCurrentAdminTokenInfo() error = %v", err)
			}
			if info.Name != tc.wantName || !slices.Equal(info.Scope, tc.wantScopes) {
				t.Fatalf("info = %+v, want name=%q scope=%v", info, tc.wantName, tc.wantScopes)
			}
		})
	}
}
