package garage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// Client provides the bucket operations required by reconciliation.
type Client interface {
	GetBucketInfo(context.Context, BucketReference) (Bucket, error)
	CreateBucket(context.Context, string) (Bucket, error)
	UpdateBucket(context.Context, string, BucketUpdate) (Bucket, error)
	AddBucketAlias(context.Context, string, string) (Bucket, error)
	RemoveBucketAlias(context.Context, string, string) (Bucket, error)
	AddBucketLocalAlias(context.Context, string, string, string) (Bucket, error)
	RemoveBucketLocalAlias(context.Context, string, string, string) (Bucket, error)
	DeleteBucket(context.Context, string) error
}

// BucketQuotas contains the storage and object limits reported or applied by Garage.
type BucketQuotas struct {
	MaxSize    *uint64 `json:"maxSize"`
	MaxObjects *uint64 `json:"maxObjects"`
}

// BucketWebsiteCondition matches website requests eligible for a routing rule redirect.
type BucketWebsiteCondition struct {
	HTTPErrorCodeReturnedEquals *int32  `json:"HttpErrorCodeReturnedEquals,omitempty"`
	KeyPrefixEquals             *string `json:"KeyPrefixEquals,omitempty"`
}

// BucketWebsiteRedirect describes how Garage rewrites or redirects matching website requests.
type BucketWebsiteRedirect struct {
	HostName             string  `json:"HostName,omitempty"`
	Protocol             string  `json:"Protocol,omitempty"`
	HTTPRedirectCode     *int32  `json:"HttpRedirectCode,omitempty"`
	ReplaceKeyPrefixWith *string `json:"ReplaceKeyPrefixWith,omitempty"`
	ReplaceKeyWith       *string `json:"ReplaceKeyWith,omitempty"`
}

// BucketWebsiteRoutingRule defines a conditional website redirect rule in Garage.
type BucketWebsiteRoutingRule struct {
	Condition *BucketWebsiteCondition `json:"Condition,omitempty"`
	Redirect  BucketWebsiteRedirect   `json:"Redirect"`
}

// BucketWebsiteConfig contains the static website configuration returned by Garage.
type BucketWebsiteConfig struct {
	IndexDocument string                     `json:"indexDocument"`
	ErrorDocument *string                    `json:"errorDocument,omitempty"`
	RoutingRules  []BucketWebsiteRoutingRule `json:"routingRules,omitempty"`
}

// BucketWebsiteAccess configures static website access via Garage's UpdateBucket endpoint.
type BucketWebsiteAccess struct {
	Enabled       bool                        `json:"enabled"`
	IndexDocument *string                     `json:"indexDocument,omitempty"`
	ErrorDocument *string                     `json:"errorDocument,omitempty"`
	RoutingRules  *[]BucketWebsiteRoutingRule `json:"routingRules,omitempty"`
}

// BucketCORSRule defines an S3 CORS rule managed through Garage's Admin API.
type BucketCORSRule struct {
	ID             string   `json:"ID,omitempty"`
	MaxAgeSeconds  *int64   `json:"MaxAgeSeconds,omitempty"`
	AllowedOrigins []string `json:"AllowedOrigin"`
	AllowedMethods []string `json:"AllowedMethod"`
	AllowedHeaders []string `json:"AllowedHeader,omitempty"`
	ExposeHeaders  []string `json:"ExposeHeader,omitempty"`
}

// BucketLifecycleFilter narrows which objects or multipart uploads a lifecycle rule matches.
type BucketLifecycleFilter struct {
	Prefix                *string
	ObjectSizeGreaterThan *int64
	ObjectSizeLessThan    *int64
}

// BucketLifecycleExpiration defines when matching objects expire in Garage.
type BucketLifecycleExpiration struct {
	Days *int64
	Date string
}

// BucketLifecycleAbortIncompleteMPU defines when incomplete multipart uploads are aborted in Garage.
type BucketLifecycleAbortIncompleteMPU struct {
	DaysAfterInitiation int64
}

// BucketLifecycleRule defines an S3 lifecycle rule managed through Garage's Admin API.
type BucketLifecycleRule struct {
	ID                             string
	Enabled                        bool
	Filter                         *BucketLifecycleFilter
	Expiration                     *BucketLifecycleExpiration
	AbortIncompleteMultipartUpload *BucketLifecycleAbortIncompleteMPU
}

type wireLifecycleFilter struct {
	And                   *wireLifecycleFilter `json:"And,omitempty"`
	Prefix                *string              `json:"Prefix,omitempty"`
	ObjectSizeGreaterThan *int64               `json:"ObjectSizeGreaterThan,omitempty"`
	ObjectSizeLessThan    *int64               `json:"ObjectSizeLessThan,omitempty"`
}

func (f wireLifecycleFilter) conditionCount() int {
	count := 0
	if f.Prefix != nil {
		count++
	}
	if f.ObjectSizeGreaterThan != nil {
		count++
	}
	if f.ObjectSizeLessThan != nil {
		count++
	}
	return count
}

type wireLifecycleExpiration struct {
	Days *int64 `json:"Days,omitempty"`
	Date string `json:"Date,omitempty"`
}

type wireLifecycleAbortIncompleteMPU struct {
	DaysAfterInitiation int64 `json:"DaysAfterInitiation"`
}

type wireLifecycleRule struct {
	ID                             string                           `json:"ID,omitempty"`
	Status                         string                           `json:"Status"`
	Filter                         *wireLifecycleFilter             `json:"Filter,omitempty"`
	Expiration                     *wireLifecycleExpiration         `json:"Expiration,omitempty"`
	AbortIncompleteMultipartUpload *wireLifecycleAbortIncompleteMPU `json:"AbortIncompleteMultipartUpload,omitempty"`
}

// MarshalJSON encodes a lifecycle rule in Garage's Admin API v2 format, wrapping multiple filter conditions in And.
func (r BucketLifecycleRule) MarshalJSON() ([]byte, error) {
	status := "Disabled"
	if r.Enabled {
		status = "Enabled"
	}
	wire := wireLifecycleRule{
		ID:     r.ID,
		Status: status,
	}
	if r.Filter != nil {
		inner := wireLifecycleFilter{
			Prefix:                r.Filter.Prefix,
			ObjectSizeGreaterThan: r.Filter.ObjectSizeGreaterThan,
			ObjectSizeLessThan:    r.Filter.ObjectSizeLessThan,
		}
		switch inner.conditionCount() {
		case 1:
			wire.Filter = &inner
		case 2, 3:
			wire.Filter = &wireLifecycleFilter{And: &inner}
		}
	}
	if r.Expiration != nil {
		wire.Expiration = &wireLifecycleExpiration{
			Days: r.Expiration.Days,
			Date: r.Expiration.Date,
		}
	}
	if r.AbortIncompleteMultipartUpload != nil {
		wire.AbortIncompleteMultipartUpload = &wireLifecycleAbortIncompleteMPU{
			DaysAfterInitiation: r.AbortIncompleteMultipartUpload.DaysAfterInitiation,
		}
	}
	return json.Marshal(wire)
}

// UnmarshalJSON decodes a lifecycle rule from Garage's Admin API v2 format, unwrapping And filters.
func (r *BucketLifecycleRule) UnmarshalJSON(data []byte) error {
	var wire wireLifecycleRule
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	var enabled bool
	switch wire.Status {
	case "Enabled":
		enabled = true
	case "Disabled":
		enabled = false
	default:
		return fmt.Errorf("garage API returned invalid lifecycle rule status %q", wire.Status)
	}
	var filter *BucketLifecycleFilter
	if wire.Filter != nil {
		src := wire.Filter
		if wire.Filter.And != nil {
			if wire.Filter.conditionCount() > 0 {
				return fmt.Errorf("garage API returned lifecycle filter with both And and direct conditions")
			}
			if wire.Filter.And.And != nil {
				return fmt.Errorf("garage API returned nested lifecycle And filter")
			}
			src = wire.Filter.And
		}
		if src.Prefix != nil || src.ObjectSizeGreaterThan != nil || src.ObjectSizeLessThan != nil {
			filter = &BucketLifecycleFilter{
				Prefix:                src.Prefix,
				ObjectSizeGreaterThan: src.ObjectSizeGreaterThan,
				ObjectSizeLessThan:    src.ObjectSizeLessThan,
			}
		}
	}
	var expiration *BucketLifecycleExpiration
	if wire.Expiration != nil {
		expiration = &BucketLifecycleExpiration{
			Days: wire.Expiration.Days,
			Date: wire.Expiration.Date,
		}
	}
	var abortMPU *BucketLifecycleAbortIncompleteMPU
	if wire.AbortIncompleteMultipartUpload != nil {
		abortMPU = &BucketLifecycleAbortIncompleteMPU{
			DaysAfterInitiation: wire.AbortIncompleteMultipartUpload.DaysAfterInitiation,
		}
	}
	*r = BucketLifecycleRule{
		ID:                             wire.ID,
		Enabled:                        enabled,
		Filter:                         filter,
		Expiration:                     expiration,
		AbortIncompleteMultipartUpload: abortMPU,
	}
	return nil
}

// BucketUpdate describes mutable bucket settings applied by UpdateBucket.
type BucketUpdate struct {
	Quotas         *BucketQuotas          `json:"quotas,omitempty"`
	WebsiteAccess  *BucketWebsiteAccess   `json:"websiteAccess,omitempty"`
	CORSRules      *[]BucketCORSRule      `json:"corsRules,omitempty"`
	LifecycleRules *[]BucketLifecycleRule `json:"lifecycleRules,omitempty"`
}

// Bucket contains the stable identity, aliases, usage counters, and configuration returned by Garage.
type Bucket struct {
	ID                             string                `json:"id"`
	GlobalAliases                  []string              `json:"globalAliases"`
	LocalAliases                   []LocalAlias          `json:"localAliases"`
	Bytes                          *int64                `json:"bytes,omitempty"`
	Objects                        *int64                `json:"objects,omitempty"`
	UnfinishedMultipartUploadBytes *int64                `json:"unfinishedMultipartUploadBytes,omitempty"`
	Quotas                         BucketQuotas          `json:"quotas"`
	WebsiteAccess                  bool                  `json:"websiteAccess"`
	WebsiteConfig                  *BucketWebsiteConfig  `json:"websiteConfig,omitempty"`
	CORSRules                      []BucketCORSRule      `json:"corsRules,omitempty"`
	LifecycleRules                 []BucketLifecycleRule `json:"lifecycleRules,omitempty"`
}

// LocalAlias identifies a bucket alias scoped to an access key.
type LocalAlias struct {
	AccessKeyID string `json:"accessKeyId"`
	Alias       string `json:"alias"`
}

// BucketReference selects a bucket by ID or global alias.
type BucketReference struct {
	ID          string
	GlobalAlias string
}

var (
	// ErrBucketAlreadyExists indicates that a bucket or alias is already claimed in Garage.
	ErrBucketAlreadyExists = errors.New("garage bucket or alias already exists")
	// ErrInvalidBucketAlias indicates that Garage rejected a bucket alias as invalid.
	ErrInvalidBucketAlias = errors.New("garage bucket alias is invalid")
	// ErrInvalidBucketConfig indicates that Garage rejected a bucket configuration update.
	ErrInvalidBucketConfig = errors.New("garage bucket configuration is invalid")
)

type bucketInfoResponse struct {
	ID                             string                `json:"id"`
	GlobalAliases                  []string              `json:"globalAliases"`
	LocalAliases                   []LocalAlias          `json:"localAliases"`
	Bytes                          *int64                `json:"bytes"`
	Objects                        *int64                `json:"objects"`
	UnfinishedMultipartUploadBytes *int64                `json:"unfinishedMultipartUploadBytes"`
	Quotas                         BucketQuotas          `json:"quotas"`
	WebsiteAccess                  bool                  `json:"websiteAccess"`
	WebsiteConfig                  *BucketWebsiteConfig  `json:"websiteConfig"`
	CORSRules                      []BucketCORSRule      `json:"corsRules"`
	LifecycleRules                 []BucketLifecycleRule `json:"lifecycleRules"`
	Keys                           []struct {
		AccessKeyID        string   `json:"accessKeyId"`
		BucketLocalAliases []string `json:"bucketLocalAliases"`
	} `json:"keys"`
}

func (r bucketInfoResponse) toBucket() Bucket {
	localAliases := slices.Clone(r.LocalAliases)
	for _, key := range r.Keys {
		for _, alias := range key.BucketLocalAliases {
			entry := LocalAlias{AccessKeyID: key.AccessKeyID, Alias: alias}
			if !slices.Contains(localAliases, entry) {
				localAliases = append(localAliases, entry)
			}
		}
	}
	if r.WebsiteConfig != nil && len(r.WebsiteConfig.RoutingRules) == 0 {
		r.WebsiteConfig.RoutingRules = nil
	}
	if len(r.CORSRules) == 0 {
		r.CORSRules = nil
	}
	if len(r.LifecycleRules) == 0 {
		r.LifecycleRules = nil
	}
	return Bucket{
		ID:                             r.ID,
		GlobalAliases:                  r.GlobalAliases,
		LocalAliases:                   localAliases,
		Bytes:                          r.Bytes,
		Objects:                        r.Objects,
		UnfinishedMultipartUploadBytes: r.UnfinishedMultipartUploadBytes,
		Quotas:                         r.Quotas,
		WebsiteAccess:                  r.WebsiteAccess,
		WebsiteConfig:                  r.WebsiteConfig,
		CORSRules:                      r.CORSRules,
		LifecycleRules:                 r.LifecycleRules,
	}
}

func (r bucketInfoResponse) validateBucket() (Bucket, error) {
	if r.ID == "" {
		return Bucket{}, fmt.Errorf("garage API returned an empty bucket ID")
	}
	if r.GlobalAliases == nil || r.Keys == nil {
		return Bucket{}, fmt.Errorf("garage API returned incomplete bucket information")
	}
	for _, key := range r.Keys {
		if key.AccessKeyID == "" || key.BucketLocalAliases == nil {
			return Bucket{}, fmt.Errorf("garage API returned incomplete bucket key information")
		}
	}
	return r.toBucket(), nil
}

// GetBucketInfo returns a bucket selected by ID or global alias.
func (c *HTTPClient) GetBucketInfo(ctx context.Context, reference BucketReference) (Bucket, error) {
	query, err := reference.query()
	if err != nil {
		return Bucket{}, err
	}

	var response bucketInfoResponse
	if err := c.doBucketJSON(ctx, http.MethodGet, "/v2/GetBucketInfo", query, nil, &response); err != nil {
		return Bucket{}, err
	}
	bucket, err := response.validateBucket()
	if err != nil {
		return Bucket{}, err
	}
	if reference.ID != "" && bucket.ID != reference.ID {
		return Bucket{}, fmt.Errorf("garage API returned unexpected bucket ID %q", bucket.ID)
	}
	if reference.GlobalAlias != "" && !slices.Contains(bucket.GlobalAliases, reference.GlobalAlias) {
		return Bucket{}, fmt.Errorf("garage API returned bucket %q without requested global alias %q", bucket.ID, reference.GlobalAlias)
	}
	return bucket, nil
}

// CreateBucket creates a bucket with the supplied global alias.
func (c *HTTPClient) CreateBucket(ctx context.Context, globalAlias string) (Bucket, error) {
	if globalAlias == "" {
		return Bucket{}, fmt.Errorf("garage bucket global alias is required")
	}

	var response bucketInfoResponse
	request := struct {
		GlobalAlias string `json:"globalAlias"`
	}{GlobalAlias: globalAlias}
	if err := c.doBucketJSON(ctx, http.MethodPost, "/v2/CreateBucket", nil, request, &response); err != nil {
		return Bucket{}, err
	}
	bucket, err := response.validateBucket()
	if err != nil {
		return Bucket{}, err
	}
	if !slices.Contains(bucket.GlobalAliases, globalAlias) {
		return Bucket{}, fmt.Errorf("garage API returned bucket %q without requested global alias %q", bucket.ID, globalAlias)
	}
	return bucket, nil
}

// UpdateBucket updates mutable bucket settings in Garage.
func (c *HTTPClient) UpdateBucket(ctx context.Context, bucketID string, update BucketUpdate) (Bucket, error) {
	if bucketID == "" {
		return Bucket{}, fmt.Errorf("garage bucket ID is required")
	}

	request := normalizeBucketUpdate(update)
	var response bucketInfoResponse
	if err := c.doBucketJSON(ctx, http.MethodPost, "/v2/UpdateBucket", url.Values{"id": {bucketID}}, request, &response); err != nil {
		return Bucket{}, err
	}
	bucket, err := response.validateBucket()
	if err != nil {
		return Bucket{}, err
	}
	if bucket.ID != bucketID {
		return Bucket{}, fmt.Errorf("garage API returned unexpected bucket ID %q", bucket.ID)
	}
	return bucket, nil
}

// AddBucketAlias attaches a global alias to an existing bucket.
func (c *HTTPClient) AddBucketAlias(ctx context.Context, bucketID, globalAlias string) (Bucket, error) {
	return c.mutateBucketAlias(ctx, "/v2/AddBucketAlias", bucketID, globalAlias)
}

// RemoveBucketAlias removes a global alias from an existing bucket.
func (c *HTTPClient) RemoveBucketAlias(ctx context.Context, bucketID, globalAlias string) (Bucket, error) {
	return c.mutateBucketAlias(ctx, "/v2/RemoveBucketAlias", bucketID, globalAlias)
}

// AddBucketLocalAlias attaches a key-scoped local alias to an existing bucket.
func (c *HTTPClient) AddBucketLocalAlias(ctx context.Context, bucketID, accessKeyID, localAlias string) (Bucket, error) {
	return c.mutateBucketLocalAlias(ctx, "/v2/AddBucketAlias", bucketID, accessKeyID, localAlias)
}

// RemoveBucketLocalAlias removes a key-scoped local alias from an existing bucket.
func (c *HTTPClient) RemoveBucketLocalAlias(ctx context.Context, bucketID, accessKeyID, localAlias string) (Bucket, error) {
	return c.mutateBucketLocalAlias(ctx, "/v2/RemoveBucketAlias", bucketID, accessKeyID, localAlias)
}

func (c *HTTPClient) mutateBucketLocalAlias(ctx context.Context, path, bucketID, accessKeyID, localAlias string) (Bucket, error) {
	if bucketID == "" || accessKeyID == "" || localAlias == "" {
		return Bucket{}, fmt.Errorf("garage bucket ID, access key ID, and local alias are required")
	}

	var response bucketInfoResponse
	request := struct {
		BucketID    string `json:"bucketId"`
		AccessKeyID string `json:"accessKeyId"`
		LocalAlias  string `json:"localAlias"`
	}{BucketID: bucketID, AccessKeyID: accessKeyID, LocalAlias: localAlias}
	if err := c.doBucketJSON(ctx, http.MethodPost, path, nil, request, &response); err != nil {
		return Bucket{}, err
	}
	bucket, err := response.validateBucket()
	if err != nil {
		return Bucket{}, err
	}
	if bucket.ID != bucketID {
		return Bucket{}, fmt.Errorf("garage API returned unexpected bucket ID %q", bucket.ID)
	}
	return bucket, nil
}

func (c *HTTPClient) mutateBucketAlias(ctx context.Context, path, bucketID, globalAlias string) (Bucket, error) {
	if bucketID == "" || globalAlias == "" {
		return Bucket{}, fmt.Errorf("garage bucket ID and global alias are required")
	}

	var response bucketInfoResponse
	request := struct {
		BucketID    string `json:"bucketId"`
		GlobalAlias string `json:"globalAlias"`
	}{BucketID: bucketID, GlobalAlias: globalAlias}
	if err := c.doBucketJSON(ctx, http.MethodPost, path, nil, request, &response); err != nil {
		return Bucket{}, err
	}
	bucket, err := response.validateBucket()
	if err != nil {
		return Bucket{}, err
	}
	if bucket.ID != bucketID {
		return Bucket{}, fmt.Errorf("garage API returned unexpected bucket ID %q", bucket.ID)
	}
	return bucket, nil
}

// DeleteBucket deletes an empty bucket by ID.
func (c *HTTPClient) DeleteBucket(ctx context.Context, bucketID string) error {
	if bucketID == "" {
		return fmt.Errorf("garage bucket ID is required")
	}

	return c.doBucketJSON(ctx, http.MethodPost, "/v2/DeleteBucket", url.Values{"id": {bucketID}}, nil, nil)
}

func (c *HTTPClient) doBucketJSON(ctx context.Context, method, path string, query url.Values, requestBody, responseBody any) error {
	message, err := c.doJSONRequest(ctx, method, path, query, requestBody, responseBody)
	return classifyBucketError(path, err, message)
}

func classifyBucketError(path string, err error, message string) error {
	if err == nil {
		return nil
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return err
	}
	switch {
	case apiErr.StatusCode == http.StatusNotFound && apiErr.Code == "NoSuchBucket":
		return fmt.Errorf("%w: %w", ErrNoSuchBucket, apiErr)
	case (path == "/v2/AddBucketAlias" || path == "/v2/RemoveBucketAlias") &&
		apiErr.StatusCode == http.StatusNotFound && apiErr.Code == "NoSuchAccessKey":
		return fmt.Errorf("%w: %w", ErrNoSuchAccessKey, apiErr)
	case (path == "/v2/CreateBucket" || path == "/v2/AddBucketAlias") && isBucketAlreadyExistsAPIError(apiErr, message):
		return fmt.Errorf("%w: %w", ErrBucketAlreadyExists, apiErr)
	case (path == "/v2/CreateBucket" || path == "/v2/AddBucketAlias") && isInvalidBucketAliasAPIError(apiErr, message):
		return fmt.Errorf("%w: %w", ErrInvalidBucketAlias, apiErr)
	case path == "/v2/UpdateBucket" && apiErr.StatusCode == http.StatusBadRequest && apiErr.Code == "InvalidRequest":
		return fmt.Errorf("%w: %w", ErrInvalidBucketConfig, apiErr)
	default:
		return err
	}
}

func isBucketAlreadyExistsAPIError(apiErr *APIError, message string) bool {
	if apiErr.StatusCode == http.StatusConflict && apiErr.Code == "BucketAlreadyExists" {
		return true
	}
	if apiErr.StatusCode == http.StatusBadRequest && apiErr.Code == "InvalidRequest" {
		return strings.Contains(strings.ToLower(strings.TrimSpace(message)), "already exists")
	}
	return false
}

func isInvalidBucketAliasAPIError(apiErr *APIError, message string) bool {
	if apiErr.StatusCode != http.StatusBadRequest {
		return false
	}
	if apiErr.Code == "InvalidBucketName" {
		return true
	}
	if apiErr.Code != "InvalidRequest" {
		return false
	}
	return strings.Contains(strings.ToLower(strings.TrimSpace(message)), "invalid bucket name")
}

func (r BucketReference) query() (url.Values, error) {
	switch {
	case r.ID != "" && r.GlobalAlias != "":
		return nil, fmt.Errorf("garage bucket reference must contain either ID or global alias")
	case r.ID != "":
		return url.Values{"id": {r.ID}}, nil
	case r.GlobalAlias != "":
		return url.Values{"globalAlias": {r.GlobalAlias}}, nil
	default:
		return nil, fmt.Errorf("garage bucket reference requires an ID or global alias")
	}
}

func normalizeBucketUpdate(update BucketUpdate) BucketUpdate {
	out := BucketUpdate{
		Quotas:         update.Quotas,
		CORSRules:      update.CORSRules,
		LifecycleRules: update.LifecycleRules,
	}
	if update.WebsiteAccess != nil {
		wa := BucketWebsiteAccess{Enabled: update.WebsiteAccess.Enabled}
		if wa.Enabled {
			wa.IndexDocument = update.WebsiteAccess.IndexDocument
			wa.ErrorDocument = update.WebsiteAccess.ErrorDocument
			if update.WebsiteAccess.RoutingRules != nil && len(*update.WebsiteAccess.RoutingRules) > 0 {
				wa.RoutingRules = update.WebsiteAccess.RoutingRules
			} else {
				// Always send an explicit array when enabled so Garage clears removed routing rules.
				empty := make([]BucketWebsiteRoutingRule, 0)
				wa.RoutingRules = &empty
			}
		}
		out.WebsiteAccess = &wa
	}
	if update.CORSRules != nil && len(*update.CORSRules) == 0 {
		// Always send an explicit array so Garage clears CORS rules on empty slices.
		empty := make([]BucketCORSRule, 0)
		out.CORSRules = &empty
	}
	if update.LifecycleRules != nil && len(*update.LifecycleRules) == 0 {
		// Always send an explicit array so Garage clears lifecycle rules on empty slices.
		empty := make([]BucketLifecycleRule, 0)
		out.LifecycleRules = &empty
	}
	return out
}
