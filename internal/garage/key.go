package garage

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

var (
	// ErrNoSuchAccessKey indicates confirmed absence for the requested ID.
	ErrNoSuchAccessKey = errors.New("garage access key not found")
	// ErrKeyAlreadyExists also covers IDs reserved by deletion records.
	ErrKeyAlreadyExists = errors.New("garage access key ID already used")
)

// AccessKeyClient manages caller-generated Garage credentials.
type AccessKeyClient interface {
	GetKeyInfo(context.Context, string, string) (AccessKey, bool, error)
	ImportKey(context.Context, string, string, string) (AccessKey, error)
	UpdateKey(context.Context, string, UpdateKeyRequest) (AccessKey, error)
	DeleteKey(context.Context, string) error
}

// SecretDigest returns the lowercase hexadecimal SHA-256 digest of a secret access key.
func SecretDigest(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// IsValidSecretDigest reports whether digest is a canonical 64-character lowercase hex SHA-256 digest.
func IsValidSecretDigest(digest string) bool {
	_, err := decodeSecretDigest(digest)
	return err == nil
}

func decodeSecretDigest(digest string) ([]byte, error) {
	if len(digest) != sha256.Size*2 {
		return nil, errors.New("expected secret digest must be a 64-character lowercase hex SHA-256 digest")
	}
	for i := range len(digest) {
		b := digest[i]
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return nil, errors.New("expected secret digest must be a 64-character lowercase hex SHA-256 digest")
		}
	}
	return hex.DecodeString(digest)
}

// AccessKeyPermissions selects cluster-wide permissions on an access key.
type AccessKeyPermissions struct {
	CreateBucket bool `json:"createBucket"`
}

// UpdateKeyRequest configures mutable access key attributes in Garage.
type UpdateKeyRequest struct {
	Name         *string               `json:"name,omitempty"`
	Allow        *AccessKeyPermissions `json:"allow,omitempty"`
	Deny         *AccessKeyPermissions `json:"deny,omitempty"`
	Expiration   *time.Time            `json:"expiration,omitempty"`
	NeverExpires bool                  `json:"neverExpires,omitempty"`
}

// AccessKey excludes credential material even when Garage returns it.
type AccessKey struct {
	ID          string               `json:"accessKeyId"`
	Name        string               `json:"name"`
	Permissions AccessKeyPermissions `json:"permissions"`
	Expiration  *time.Time           `json:"expiration,omitempty"`
	Expired     bool                 `json:"expired"`
}

// GetKeyInfo verifies a nonempty expected SHA-256 secret digest in constant time and otherwise requests metadata only.
func (c *HTTPClient) GetKeyInfo(ctx context.Context, id, expectedSecretDigest string) (AccessKey, bool, error) {
	if id == "" {
		return AccessKey{}, false, errors.New("access key ID is required")
	}
	var expectedDigest []byte
	if expectedSecretDigest != "" {
		var err error
		expectedDigest, err = decodeSecretDigest(expectedSecretDigest)
		if err != nil {
			return AccessKey{}, false, err
		}
	}
	var result struct {
		AccessKey
		Secret string `json:"secretAccessKey"`
	}
	query := url.Values{"id": {id}}
	if len(expectedDigest) > 0 {
		query.Set("showSecretKey", "true")
	}
	if err := c.doKeyRequest(ctx, http.MethodGet, "/v2/GetKeyInfo", query, nil, &result); err != nil {
		return AccessKey{}, false, err
	}
	if result.ID != id || (len(expectedDigest) > 0 && result.Secret == "") {
		return AccessKey{}, false, errors.New("garage returned unverifiable access key information")
	}
	if len(expectedDigest) == 0 {
		return result.AccessKey, false, nil
	}
	actualDigest := sha256.Sum256([]byte(result.Secret))
	return result.AccessKey, subtle.ConstantTimeCompare(expectedDigest, actualDigest[:]) == 1, nil
}

// ImportKey uses credentials persisted by the caller before dispatch.
func (c *HTTPClient) ImportKey(ctx context.Context, id, secret, name string) (AccessKey, error) {
	if id == "" || secret == "" {
		return AccessKey{}, errors.New("access key ID and secret are required")
	}
	request := struct {
		ID     string `json:"accessKeyId"`
		Name   string `json:"name"`
		Secret string `json:"secretAccessKey"`
	}{ID: id, Name: name, Secret: secret}
	var key AccessKey
	if err := c.doKeyRequest(ctx, http.MethodPost, "/v2/ImportKey", nil, request, &key); err != nil {
		return AccessKey{}, err
	}
	if key.ID != id {
		return AccessKey{}, errors.New("garage returned an unexpected imported access key ID")
	}
	return key, nil
}

// UpdateKey updates mutable metadata, permissions, and expiration for an access key.
func (c *HTTPClient) UpdateKey(ctx context.Context, id string, request UpdateKeyRequest) (AccessKey, error) {
	if id == "" {
		return AccessKey{}, errors.New("access key ID is required")
	}
	if request.Expiration != nil && request.NeverExpires {
		return AccessKey{}, errors.New("expiration and neverExpires cannot both be set")
	}
	var key AccessKey
	if err := c.doKeyRequest(ctx, http.MethodPost, "/v2/UpdateKey", url.Values{"id": {id}}, request, &key); err != nil {
		return AccessKey{}, err
	}
	if key.ID != id {
		return AccessKey{}, errors.New("garage returned an unexpected updated access key ID")
	}
	return key, nil
}

// DeleteKey treats confirmed absence as successful deletion.
func (c *HTTPClient) DeleteKey(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("access key ID is required")
	}
	err := c.doKeyRequest(ctx, http.MethodPost, "/v2/DeleteKey", url.Values{"id": {id}}, nil, nil)
	if errors.Is(err, ErrNoSuchAccessKey) {
		return nil
	}
	return err
}

// Garage and intermediaries can echo credentials in arbitrary diagnostics.
func (c *HTTPClient) doKeyRequest(ctx context.Context, method, path string, query url.Values, body, result any) error {
	err := c.doJSON(ctx, method, path, query, body, result)
	if err == nil {
		return nil
	}
	var api *APIError
	if errors.As(err, &api) {
		switch {
		case api.StatusCode == http.StatusNotFound && api.Code == "NoSuchBucket" && (path == "/v2/GetBucketInfo" || path == "/v2/AllowBucketKey" || path == "/v2/DenyBucketKey"):
			return ErrNoSuchBucket
		case path != "/v2/ImportKey" && api.StatusCode == http.StatusNotFound && api.Code == "NoSuchAccessKey":
			return ErrNoSuchAccessKey
		case path == "/v2/ImportKey" && api.StatusCode == http.StatusConflict && api.Code == "KeyAlreadyExists":
			return ErrKeyAlreadyExists
		}
		return &APIError{StatusCode: api.StatusCode, Status: formatHTTPStatus(api.StatusCode)}
	}
	if errors.Is(err, ErrResponseTooLarge) {
		return fmt.Errorf("garage %s request failed: %w", path, ErrResponseTooLarge)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("garage %s request failed or returned an invalid response", path)
}
