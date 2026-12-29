package garage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	// ErrInvalidLayout indicates that Garage definitively rejected a layout staging request as invalid.
	ErrInvalidLayout = errors.New("garage rejected layout assignment")
	// ErrLayoutApplyRejected indicates that Garage definitively rejected applying the staged layout.
	ErrLayoutApplyRejected = errors.New("garage rejected layout apply")
	// ErrNoSuchAdminToken indicates confirmed absence of the requested Garage admin token.
	ErrNoSuchAdminToken = errors.New("garage admin token not found")
	// ErrInvalidAdminToken indicates that Garage rejected an admin token lookup as invalid.
	ErrInvalidAdminToken = errors.New("garage admin token is invalid")
	// ErrAdminTokenRejected indicates that Garage rejected the configured admin bearer token.
	ErrAdminTokenRejected = errors.New("garage rejected admin token")
)

// LayoutClient is the layout subset of the Garage Admin API.
type LayoutClient interface {
	GetClusterStatus(context.Context) (ClusterStatus, error)
	PreviewClusterLayoutChanges(context.Context) (LayoutPreview, error)
	GetClusterLayout(context.Context) (ClusterLayout, error)
	UpdateClusterLayout(context.Context, LayoutUpdateRequest) (ClusterLayout, error)
	ApplyClusterLayout(context.Context, int64) (ApplyLayoutResult, error)
}

// ClusterStatus is the v2 GetClusterStatus response.
type ClusterStatus struct {
	LayoutVersion uint64 `json:"layoutVersion"`
	Nodes         []Node `json:"nodes"`
}

// Node is a known Garage node.
type Node struct {
	ID       string      `json:"id"`
	IsUp     bool        `json:"isUp"`
	Role     *LayoutRole `json:"role,omitempty"`
	Draining bool        `json:"draining"`
}

// LayoutRole is a role returned by Garage's layout API.
type LayoutRole struct {
	ID               string   `json:"id"`
	Zone             string   `json:"zone"`
	Tags             []string `json:"tags"`
	Capacity         *uint64  `json:"capacity,omitempty"`
	StoredPartitions *uint64  `json:"storedPartitions,omitempty"`
	UsableCapacity   *uint64  `json:"usableCapacity,omitempty"`
}

// LayoutRoleChange is either a removal or a complete role assignment.
type LayoutRoleChange struct {
	ID       string
	Remove   bool
	Zone     string
	Tags     []string
	Capacity *uint64
}

// LayoutParameters contains the raw v2 layout parameter representation.
type LayoutParameters struct {
	ZoneRedundancy json.RawMessage `json:"zoneRedundancy"`
}

// ClusterLayout is the v2 GetClusterLayout response.
type ClusterLayout struct {
	Version           uint64             `json:"version"`
	Roles             []LayoutRole       `json:"roles"`
	Parameters        LayoutParameters   `json:"parameters"`
	PartitionSize     uint64             `json:"partitionSize"`
	StagedRoleChanges []LayoutRoleChange `json:"stagedRoleChanges"`
	StagedParameters  *LayoutParameters  `json:"stagedParameters,omitempty"`
}

// LayoutUpdateRequest is the v2 UpdateClusterLayout request.
type LayoutUpdateRequest struct {
	Roles      []LayoutRoleChange `json:"roles"`
	Parameters *LayoutParameters  `json:"parameters,omitempty"`
}

// LayoutPreview is the v2 PreviewClusterLayoutChanges response.
type LayoutPreview struct {
	Error     string         `json:"error,omitempty"`
	Message   []string       `json:"message,omitempty"`
	NewLayout *ClusterLayout `json:"newLayout,omitempty"`
}

// ApplyLayoutResult is the v2 ApplyClusterLayout response.
type ApplyLayoutResult struct {
	Message []string      `json:"message"`
	Layout  ClusterLayout `json:"layout"`
}

// AdminTokenInfo is the metadata returned for a Garage admin token.
type AdminTokenInfo struct {
	Name    string   `json:"name"`
	ID      *string  `json:"id"`
	Expired bool     `json:"expired"`
	Scope   []string `json:"scope"`
}

// CreatedAdminToken contains the bearer secret returned once by Garage.
type CreatedAdminToken struct {
	SecretToken string `json:"secretToken"`
	AdminTokenInfo
}

// RemovalChange creates an explicit Garage role removal.
func RemovalChange(id string) LayoutRoleChange {
	return LayoutRoleChange{ID: id, Remove: true}
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	clone := *value
	return &clone
}

// MarshalJSON encodes a Garage role change in the v2 wire shape.
func (c LayoutRoleChange) MarshalJSON() ([]byte, error) {
	if c.Remove {
		return json.Marshal(struct {
			ID     string `json:"id"`
			Remove bool   `json:"remove"`
		}{ID: c.ID, Remove: true})
	}
	tags := c.Tags
	if tags == nil {
		tags = []string{}
	}
	return json.Marshal(struct {
		ID       string   `json:"id"`
		Zone     string   `json:"zone"`
		Tags     []string `json:"tags"`
		Capacity *uint64  `json:"capacity,omitempty"`
	}{ID: c.ID, Zone: c.Zone, Tags: tags, Capacity: c.Capacity})
}

// UnmarshalJSON decodes a Garage role change from the v2 wire shape.
func (c *LayoutRoleChange) UnmarshalJSON(data []byte) error {
	var wire struct {
		ID       string   `json:"id"`
		Remove   *bool    `json:"remove"`
		Zone     string   `json:"zone"`
		Tags     []string `json:"tags"`
		Capacity *uint64  `json:"capacity"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*c = LayoutRoleChange{ID: wire.ID, Zone: wire.Zone, Tags: wire.Tags, Capacity: wire.Capacity}
	if wire.Remove != nil && *wire.Remove {
		c.Remove = true
		c.Zone = ""
		c.Tags = nil
		c.Capacity = nil
	}
	return nil
}

type clusterStatusResponse struct {
	LayoutVersion *uint64 `json:"layoutVersion"`
	Nodes         []Node  `json:"nodes"`
}

func (r clusterStatusResponse) clusterStatus() (ClusterStatus, error) {
	if r.LayoutVersion == nil || r.Nodes == nil {
		return ClusterStatus{}, errors.New("garage returned incomplete cluster status")
	}
	return ClusterStatus{
		LayoutVersion: *r.LayoutVersion,
		Nodes:         r.Nodes,
	}, nil
}

type clusterLayoutResponse struct {
	Version           *uint64            `json:"version"`
	Roles             []LayoutRole       `json:"roles"`
	Parameters        LayoutParameters   `json:"parameters"`
	PartitionSize     uint64             `json:"partitionSize"`
	StagedRoleChanges []LayoutRoleChange `json:"stagedRoleChanges"`
	StagedParameters  *LayoutParameters  `json:"stagedParameters,omitempty"`
}

func (r clusterLayoutResponse) clusterLayout() (ClusterLayout, error) {
	if r.Version == nil || r.Roles == nil || r.StagedRoleChanges == nil {
		return ClusterLayout{}, errors.New("garage returned incomplete cluster layout")
	}
	return ClusterLayout{
		Version:           *r.Version,
		Roles:             r.Roles,
		Parameters:        r.Parameters,
		PartitionSize:     r.PartitionSize,
		StagedRoleChanges: r.StagedRoleChanges,
		StagedParameters:  r.StagedParameters,
	}, nil
}

type applyLayoutResponse struct {
	Message []string               `json:"message"`
	Layout  *clusterLayoutResponse `json:"layout"`
}

func (r applyLayoutResponse) applyResult() (ApplyLayoutResult, error) {
	if r.Layout == nil {
		return ApplyLayoutResult{}, errors.New("garage returned incomplete apply layout response")
	}
	layout, err := r.Layout.clusterLayout()
	if err != nil {
		return ApplyLayoutResult{}, err
	}
	return ApplyLayoutResult{Message: r.Message, Layout: layout}, nil
}

// GetClusterStatus returns Garage's known nodes and current layout version.
func (c *HTTPClient) GetClusterStatus(ctx context.Context) (ClusterStatus, error) {
	var response clusterStatusResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v2/GetClusterStatus", nil, nil, &response); err != nil {
		return ClusterStatus{}, err
	}
	return response.clusterStatus()
}

// PreviewClusterLayoutChanges asks Garage to compute the staged layout.
func (c *HTTPClient) PreviewClusterLayoutChanges(ctx context.Context) (LayoutPreview, error) {
	var response LayoutPreview
	if err := c.doJSON(ctx, http.MethodPost, "/v2/PreviewClusterLayoutChanges", nil, nil, &response); err != nil {
		return LayoutPreview{}, err
	}
	return response, nil
}

// GetClusterLayout returns current and staged Garage layout state.
func (c *HTTPClient) GetClusterLayout(ctx context.Context) (ClusterLayout, error) {
	var response clusterLayoutResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v2/GetClusterLayout", nil, nil, &response); err != nil {
		return ClusterLayout{}, err
	}
	return response.clusterLayout()
}

// UpdateClusterLayout stages one complete Garage role batch.
func (c *HTTPClient) UpdateClusterLayout(ctx context.Context, request LayoutUpdateRequest) (ClusterLayout, error) {
	var response clusterLayoutResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v2/UpdateClusterLayout", nil, request, &response); err != nil {
		return ClusterLayout{}, classifyLayoutUpdateError(err)
	}
	return response.clusterLayout()
}

// ApplyClusterLayout commits the staged Garage layout at version+1.
func (c *HTTPClient) ApplyClusterLayout(ctx context.Context, version int64) (ApplyLayoutResult, error) {
	if version < 0 {
		return ApplyLayoutResult{}, fmt.Errorf("garage layout version must not be negative")
	}
	var response applyLayoutResponse
	request := struct {
		Version uint64 `json:"version"`
	}{Version: uint64(version)}
	if err := c.doJSON(ctx, http.MethodPost, "/v2/ApplyClusterLayout", nil, request, &response); err != nil {
		return ApplyLayoutResult{}, classifyLayoutApplyError(err)
	}
	return response.applyResult()
}

// GetCurrentAdminTokenInfo returns metadata and scopes for the configured admin token.
func (c *HTTPClient) GetCurrentAdminTokenInfo(ctx context.Context) (AdminTokenInfo, error) {
	var response struct {
		Name    string   `json:"name"`
		ID      *string  `json:"id"`
		Expired *bool    `json:"expired"`
		Scope   []string `json:"scope"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/v2/GetCurrentAdminTokenInfo", nil, nil, &response); err != nil {
		return AdminTokenInfo{}, classifyCurrentAdminTokenError(err)
	}
	if response.Scope == nil || response.Expired == nil {
		return AdminTokenInfo{}, errors.New("garage API returned incomplete admin token info")
	}
	return AdminTokenInfo{
		Name:    response.Name,
		ID:      response.ID,
		Expired: *response.Expired,
		Scope:   response.Scope,
	}, nil
}

// ExecResult is the result of one command executed in a Garage pod.
type ExecResult struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int
}

// ExecRunner executes a command without interpreting its streams.
type ExecRunner interface {
	Run(context.Context, []string, io.Reader) (ExecResult, error)
}

// ExecLayoutClient invokes Garage's machine-readable JSON API through pod exec.
type ExecLayoutClient struct {
	runner  ExecRunner
	command []string
}

// NewExecLayoutClient creates a layout client using the supplied command prefix.
func NewExecLayoutClient(runner ExecRunner, command ...string) *ExecLayoutClient {
	return &ExecLayoutClient{runner: runner, command: slices.Clone(command)}
}

// GetClusterStatus invokes GetClusterStatus through Garage's CLI JSON API.
func (c *ExecLayoutClient) GetClusterStatus(ctx context.Context) (ClusterStatus, error) {
	var response clusterStatusResponse
	if err := c.invoke(ctx, "GetClusterStatus", nil, &response); err != nil {
		return ClusterStatus{}, err
	}
	return response.clusterStatus()
}

// PreviewClusterLayoutChanges invokes PreviewClusterLayoutChanges through exec.
func (c *ExecLayoutClient) PreviewClusterLayoutChanges(ctx context.Context) (LayoutPreview, error) {
	var response LayoutPreview
	if err := c.invoke(ctx, "PreviewClusterLayoutChanges", nil, &response); err != nil {
		return LayoutPreview{}, err
	}
	return response, nil
}

// GetClusterLayout invokes GetClusterLayout through exec.
func (c *ExecLayoutClient) GetClusterLayout(ctx context.Context) (ClusterLayout, error) {
	var response clusterLayoutResponse
	if err := c.invoke(ctx, "GetClusterLayout", nil, &response); err != nil {
		return ClusterLayout{}, err
	}
	return response.clusterLayout()
}

// UpdateClusterLayout invokes UpdateClusterLayout through exec.
func (c *ExecLayoutClient) UpdateClusterLayout(ctx context.Context, request LayoutUpdateRequest) (ClusterLayout, error) {
	var response clusterLayoutResponse
	if err := c.invoke(ctx, "UpdateClusterLayout", request, &response); err != nil {
		return ClusterLayout{}, classifyLayoutUpdateError(err)
	}
	return response.clusterLayout()
}

// ApplyClusterLayout invokes ApplyClusterLayout through exec.
func (c *ExecLayoutClient) ApplyClusterLayout(ctx context.Context, version int64) (ApplyLayoutResult, error) {
	if version < 0 {
		return ApplyLayoutResult{}, fmt.Errorf("garage layout version must not be negative")
	}
	var response applyLayoutResponse
	if err := c.invoke(ctx, "ApplyClusterLayout", struct {
		Version uint64 `json:"version"`
	}{Version: uint64(version)}, &response); err != nil {
		return ApplyLayoutResult{}, classifyLayoutApplyError(err)
	}
	return response.applyResult()
}

// ListAdminTokens lists all admin token metadata records known to Garage.
func (c *ExecLayoutClient) ListAdminTokens(ctx context.Context) ([]AdminTokenInfo, error) {
	var response []AdminTokenInfo
	if err := c.invoke(ctx, "ListAdminTokens", nil, &response); err != nil {
		return nil, err
	}
	return response, nil
}

// GetAdminTokenInfo reads one token by its exact Garage token ID.
func (c *ExecLayoutClient) GetAdminTokenInfo(ctx context.Context, id string) (AdminTokenInfo, error) {
	var response AdminTokenInfo
	if err := c.invoke(ctx, "GetAdminTokenInfo", struct {
		ID string `json:"id"`
	}{ID: id}, &response); err != nil {
		return AdminTokenInfo{}, classifyAdminTokenError(err)
	}
	return response, nil
}

// CreateAdminToken creates a scoped token and returns its one-time bearer secret.
func (c *ExecLayoutClient) CreateAdminToken(ctx context.Context, name string, scope []string) (CreatedAdminToken, error) {
	var response CreatedAdminToken
	if err := c.invoke(ctx, "CreateAdminToken", struct {
		Name  string   `json:"name"`
		Scope []string `json:"scope"`
	}{Name: name, Scope: slices.Clone(scope)}, &response); err != nil {
		return CreatedAdminToken{}, err
	}
	return response, nil
}

// ErrAdminTokenOwnershipMismatch indicates that the token identity could not be verified.
var ErrAdminTokenOwnershipMismatch = errors.New("admin token ownership mismatch")

// RevokeAdminToken removes a token only if its ID and name both match.
func (c *ExecLayoutClient) RevokeAdminToken(ctx context.Context, id, name string) error {
	if id == "" || name == "" {
		return errors.New("admin token ID and name are required")
	}
	info, err := c.GetAdminTokenInfo(ctx, id)
	if err == nil {
		if info.ID == nil || *info.ID != id || info.Name != name {
			return ErrAdminTokenOwnershipMismatch
		}
		var result struct{}
		err = classifyAdminTokenError(c.invoke(ctx, "DeleteAdminToken", struct {
			ID string `json:"id"`
		}{id}, &result))
	}
	if errors.Is(err, ErrNoSuchAdminToken) {
		return nil
	}
	return err
}

func classifyLayoutUpdateError(err error) error {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusBadRequest && apiErr.Code == "InvalidRequest" {
		return fmt.Errorf("%w: %w", ErrInvalidLayout, apiErr)
	}
	return err
}

func classifyLayoutApplyError(err error) error {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Definitive {
		return fmt.Errorf("%w: %w", ErrLayoutApplyRejected, apiErr)
	}
	return err
}

func classifyCurrentAdminTokenError(err error) error {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Definitive && apiErr.StatusCode == http.StatusForbidden && apiErr.Code == "AccessDenied" {
		return fmt.Errorf("%w: %w", ErrAdminTokenRejected, apiErr)
	}
	return err
}

func classifyAdminTokenError(err error) error {
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return err
	}
	switch {
	case apiErr.StatusCode == http.StatusNotFound && apiErr.Code == "NoSuchAdminToken":
		return fmt.Errorf("%w: %w", ErrNoSuchAdminToken, apiErr)
	case apiErr.StatusCode == http.StatusBadRequest && apiErr.Code == "InvalidRequest":
		return fmt.Errorf("%w: %w", ErrInvalidAdminToken, apiErr)
	default:
		return err
	}
}

func (c *ExecLayoutClient) invoke(ctx context.Context, endpoint string, request any, response any) error {
	if c == nil || c.runner == nil {
		return fmt.Errorf("garage exec runner is required")
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("encode Garage JSON API request: %w", err)
	}
	args := append(slices.Clone(c.command), "json-api", endpoint, "-")
	result, err := c.runner.Run(ctx, args, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("execute Garage JSON API request: %w", err)
	}
	if result.ExitCode != 0 {
		return parseCLIAPIError(result.Stderr, result.ExitCode)
	}
	if err := json.Unmarshal(result.Stdout, response); err != nil {
		return fmt.Errorf("decode Garage JSON API response: %w", err)
	}
	return nil
}

var cliAPIErrorPattern = regexp.MustCompile(`(?s)(?:^|\n)Error:\s+([A-Za-z0-9_]+)\s+\(([0-9]{3})\):\s*(.*)\z`)

func parseCLIAPIError(stderr []byte, exitCode int) error {
	text := strings.TrimSpace(string(stderr))
	matches := cliAPIErrorPattern.FindStringSubmatch(text)
	if len(matches) == 4 {
		statusCode, _ := strconv.Atoi(matches[2])
		return newAPIError(statusCode, matches[1])
	}
	return &APIError{
		Status: fmt.Sprintf("Garage CLI exited with status %d", exitCode),
	}
}
