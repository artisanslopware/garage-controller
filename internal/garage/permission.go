package garage

import (
	"context"
	"errors"
	"net/http"
	"net/url"
)

// ErrNoSuchBucket indicates confirmed absence of the requested bucket.
var ErrNoSuchBucket = errors.New("garage bucket not found")

// BucketPermissionClient operates on stable bucket and access key IDs.
type BucketPermissionClient interface {
	GetBucketKeyPermissions(context.Context, string, string) (BucketPermissions, error)
	AllowBucketKey(context.Context, string, string, BucketPermissions) error
	DenyBucketKey(context.Context, string, string, BucketPermissions) error
}

// BucketPermissions selects independent Garage permissions.
type BucketPermissions struct {
	Read  bool `json:"read"`
	Write bool `json:"write"`
	Owner bool `json:"owner"`
}

type bucketPermissionResponse struct {
	ID   string `json:"id"`
	Keys []struct {
		AccessKeyID string `json:"accessKeyId"`
		Permissions struct {
			Read  *bool `json:"read"`
			Write *bool `json:"write"`
			Owner *bool `json:"owner"`
		} `json:"permissions"`
	} `json:"keys"`
}

// An omitted key means no grant only when Garage returned a complete key list.
func (b bucketPermissionResponse) permissions(bucketID, keyID string) (BucketPermissions, error) {
	if b.ID != bucketID || b.Keys == nil {
		return BucketPermissions{}, errors.New("garage returned incomplete bucket information")
	}
	var result BucketPermissions
	found := false
	for _, key := range b.Keys {
		p := key.Permissions
		if key.AccessKeyID == "" || p.Read == nil || p.Write == nil || p.Owner == nil {
			return BucketPermissions{}, errors.New("garage returned incomplete key permissions")
		}
		if key.AccessKeyID != keyID {
			continue
		}
		if found {
			return BucketPermissions{}, errors.New("garage returned duplicate key permissions")
		}
		found = true
		result = BucketPermissions{Read: *p.Read, Write: *p.Write, Owner: *p.Owner}
	}
	return result, nil
}

// GetBucketKeyPermissions observes grants without inferring access key existence.
func (c *HTTPClient) GetBucketKeyPermissions(ctx context.Context, bucketID, keyID string) (BucketPermissions, error) {
	if bucketID == "" || keyID == "" {
		return BucketPermissions{}, errors.New("bucket and access key IDs are required")
	}
	var result bucketPermissionResponse
	if err := c.doKeyRequest(ctx, http.MethodGet, "/v2/GetBucketInfo", url.Values{"id": {bucketID}}, nil, &result); err != nil {
		return BucketPermissions{}, err
	}
	return result.permissions(bucketID, keyID)
}

// AllowBucketKey grants only the selected permissions.
func (c *HTTPClient) AllowBucketKey(ctx context.Context, bucketID, keyID string, permissions BucketPermissions) error {
	return c.changeBucketPermissions(ctx, "/v2/AllowBucketKey", bucketID, keyID, permissions)
}

// DenyBucketKey revokes only the selected permissions.
func (c *HTTPClient) DenyBucketKey(ctx context.Context, bucketID, keyID string, permissions BucketPermissions) error {
	return c.changeBucketPermissions(ctx, "/v2/DenyBucketKey", bucketID, keyID, permissions)
}

func (c *HTTPClient) changeBucketPermissions(ctx context.Context, path, bucketID, keyID string, permissions BucketPermissions) error {
	if bucketID == "" || keyID == "" {
		return errors.New("bucket and access key IDs are required")
	}
	if permissions == (BucketPermissions{}) {
		return nil
	}
	body := struct {
		BucketID    string            `json:"bucketId"`
		AccessKeyID string            `json:"accessKeyId"`
		Permissions BucketPermissions `json:"permissions"`
	}{bucketID, keyID, permissions}
	var result bucketPermissionResponse
	if err := c.doKeyRequest(ctx, http.MethodPost, path, nil, body, &result); err != nil {
		return err
	}
	_, err := result.permissions(bucketID, keyID)
	return err
}
