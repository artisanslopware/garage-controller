//go:build envtest

package controller

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
)

const envtestNodeID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

type envtestGarageKey struct {
	key    garage.AccessKey
	secret string
}

type envtestGarage struct {
	mu           sync.Mutex
	nextBucketID int
	buckets      map[string]*garage.Bucket
	keys         map[string]*envtestGarageKey
	deletedKeys  map[string]bool
	perms        map[string]map[string]garage.BucketPermissions
	layout       garage.ClusterLayout
}

func newEnvtestGarage() *envtestGarage {
	return &envtestGarage{
		buckets:     make(map[string]*garage.Bucket),
		keys:        make(map[string]*envtestGarageKey),
		deletedKeys: make(map[string]bool),
		perms:       make(map[string]map[string]garage.BucketPermissions),
		layout: garage.ClusterLayout{
			Version:       0,
			Roles:         []garage.LayoutRole{},
			PartitionSize: 1024 * 1024 * 1024,
		},
	}
}

func cloneBucket(b *garage.Bucket) garage.Bucket {
	out := *b
	out.GlobalAliases = slices.Clone(b.GlobalAliases)
	out.LocalAliases = slices.Clone(b.LocalAliases)
	out.CORSRules = slices.Clone(b.CORSRules)
	out.LifecycleRules = cloneTestLifecycleRules(b.LifecycleRules)
	if b.Quotas.MaxSize != nil {
		v := *b.Quotas.MaxSize
		out.Quotas.MaxSize = &v
	}
	if b.Quotas.MaxObjects != nil {
		v := *b.Quotas.MaxObjects
		out.Quotas.MaxObjects = &v
	}
	return out
}

func (g *envtestGarage) GetBucketInfo(_ context.Context, ref garage.BucketReference) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if ref.ID != "" {
		b, ok := g.buckets[ref.ID]
		if !ok {
			return garage.Bucket{}, garage.ErrNoSuchBucket
		}
		return cloneBucket(b), nil
	}
	for _, b := range g.buckets {
		if slices.Contains(b.GlobalAliases, ref.GlobalAlias) {
			return cloneBucket(b), nil
		}
	}
	return garage.Bucket{}, garage.ErrNoSuchBucket
}

func (g *envtestGarage) CreateBucket(_ context.Context, globalAlias string) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, b := range g.buckets {
		if slices.Contains(b.GlobalAliases, globalAlias) {
			return garage.Bucket{}, garage.ErrBucketAlreadyExists
		}
	}
	g.nextBucketID++
	id := fmt.Sprintf("bucket-%d", g.nextBucketID)
	b := &garage.Bucket{
		ID:            id,
		GlobalAliases: []string{globalAlias},
	}
	g.buckets[id] = b
	return cloneBucket(b), nil
}

func (g *envtestGarage) UpdateBucket(_ context.Context, id string, update garage.BucketUpdate) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	b, ok := g.buckets[id]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	if update.Quotas != nil {
		b.Quotas = garage.BucketQuotas{}
		if update.Quotas.MaxSize != nil {
			v := *update.Quotas.MaxSize
			b.Quotas.MaxSize = &v
		}
		if update.Quotas.MaxObjects != nil {
			v := *update.Quotas.MaxObjects
			b.Quotas.MaxObjects = &v
		}
	}
	if update.WebsiteAccess != nil {
		b.WebsiteAccess = update.WebsiteAccess.Enabled
		if update.WebsiteAccess.Enabled {
			cfg := &garage.BucketWebsiteConfig{}
			if update.WebsiteAccess.IndexDocument != nil {
				cfg.IndexDocument = *update.WebsiteAccess.IndexDocument
			}
			cfg.ErrorDocument = update.WebsiteAccess.ErrorDocument
			if update.WebsiteAccess.RoutingRules != nil {
				cfg.RoutingRules = slices.Clone(*update.WebsiteAccess.RoutingRules)
			}
			b.WebsiteConfig = cfg
		} else {
			b.WebsiteConfig = nil
		}
	}
	if update.CORSRules != nil {
		b.CORSRules = slices.Clone(*update.CORSRules)
	}
	if update.LifecycleRules != nil {
		b.LifecycleRules = cloneTestLifecycleRules(*update.LifecycleRules)
	}
	return cloneBucket(b), nil
}

func (g *envtestGarage) AddBucketAlias(_ context.Context, id, globalAlias string) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	b, ok := g.buckets[id]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	for otherID, other := range g.buckets {
		if otherID != id && slices.Contains(other.GlobalAliases, globalAlias) {
			return garage.Bucket{}, garage.ErrBucketAlreadyExists
		}
	}
	if !slices.Contains(b.GlobalAliases, globalAlias) {
		b.GlobalAliases = append(b.GlobalAliases, globalAlias)
	}
	return cloneBucket(b), nil
}

func (g *envtestGarage) RemoveBucketAlias(_ context.Context, id, globalAlias string) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	b, ok := g.buckets[id]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	if !slices.Contains(b.GlobalAliases, globalAlias) {
		return garage.Bucket{}, fmt.Errorf("global alias %q not found on bucket %q", globalAlias, id)
	}
	if len(b.GlobalAliases) == 1 && len(b.LocalAliases) == 0 {
		return garage.Bucket{}, fmt.Errorf("cannot remove sole alias %q from bucket %q", globalAlias, id)
	}
	b.GlobalAliases = slices.DeleteFunc(b.GlobalAliases, func(a string) bool { return a == globalAlias })
	return cloneBucket(b), nil
}

func (g *envtestGarage) AddBucketLocalAlias(_ context.Context, id, accessKeyID, alias string) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	b, ok := g.buckets[id]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	if _, ok := g.keys[accessKeyID]; !ok {
		return garage.Bucket{}, garage.ErrNoSuchAccessKey
	}
	entry := garage.LocalAlias{AccessKeyID: accessKeyID, Alias: alias}
	if !slices.Contains(b.LocalAliases, entry) {
		b.LocalAliases = append(b.LocalAliases, entry)
	}
	return cloneBucket(b), nil
}

func (g *envtestGarage) RemoveBucketLocalAlias(_ context.Context, id, accessKeyID, alias string) (garage.Bucket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	b, ok := g.buckets[id]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	b.LocalAliases = slices.DeleteFunc(b.LocalAliases, func(a garage.LocalAlias) bool {
		return a.AccessKeyID == accessKeyID && a.Alias == alias
	})
	return cloneBucket(b), nil
}

func (g *envtestGarage) DeleteBucket(_ context.Context, id string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.buckets[id]; !ok {
		return garage.ErrNoSuchBucket
	}
	delete(g.buckets, id)
	delete(g.perms, id)
	return nil
}

func (g *envtestGarage) GetKeyInfo(_ context.Context, id, expectedSecretDigest string) (garage.AccessKey, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	stored, ok := g.keys[id]
	if !ok {
		return garage.AccessKey{}, false, garage.ErrNoSuchAccessKey
	}
	matches := expectedSecretDigest != "" && garage.SecretDigest(stored.secret) == expectedSecretDigest
	key := stored.key
	if key.Expiration != nil && !time.Now().Before(key.Expiration.UTC()) {
		key.Expired = true
	}
	return key, matches, nil
}

func (g *envtestGarage) ImportKey(_ context.Context, id, secret, name string) (garage.AccessKey, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.keys[id]; exists || g.deletedKeys[id] {
		return garage.AccessKey{}, garage.ErrKeyAlreadyExists
	}
	k := garage.AccessKey{ID: id, Name: name}
	g.keys[id] = &envtestGarageKey{key: k, secret: secret}
	return k, nil
}

func (g *envtestGarage) UpdateKey(_ context.Context, id string, req garage.UpdateKeyRequest) (garage.AccessKey, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	stored, ok := g.keys[id]
	if !ok {
		return garage.AccessKey{}, garage.ErrNoSuchAccessKey
	}
	if req.Name != nil {
		stored.key.Name = *req.Name
	}
	if req.Allow != nil && req.Allow.CreateBucket {
		stored.key.Permissions.CreateBucket = true
	}
	if req.Deny != nil && req.Deny.CreateBucket {
		stored.key.Permissions.CreateBucket = false
	}
	if req.NeverExpires {
		stored.key.Expiration = nil
	} else if req.Expiration != nil {
		exp := *req.Expiration
		stored.key.Expiration = &exp
	}
	return stored.key, nil
}

func (g *envtestGarage) DeleteKey(_ context.Context, id string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.keys[id]; !ok {
		return garage.ErrNoSuchAccessKey
	}
	delete(g.keys, id)
	g.deletedKeys[id] = true
	for _, b := range g.buckets {
		b.LocalAliases = slices.DeleteFunc(b.LocalAliases, func(a garage.LocalAlias) bool {
			return a.AccessKeyID == id
		})
	}
	for _, byKey := range g.perms {
		delete(byKey, id)
	}
	return nil
}

func (g *envtestGarage) GetBucketKeyPermissions(_ context.Context, bucketID, keyID string) (garage.BucketPermissions, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.buckets[bucketID]; !ok {
		return garage.BucketPermissions{}, garage.ErrNoSuchBucket
	}
	if _, ok := g.keys[keyID]; !ok {
		return garage.BucketPermissions{}, garage.ErrNoSuchAccessKey
	}
	return g.perms[bucketID][keyID], nil
}

func (g *envtestGarage) AllowBucketKey(_ context.Context, bucketID, keyID string, allow garage.BucketPermissions) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.buckets[bucketID]; !ok {
		return garage.ErrNoSuchBucket
	}
	if _, ok := g.keys[keyID]; !ok {
		return garage.ErrNoSuchAccessKey
	}
	if g.perms[bucketID] == nil {
		g.perms[bucketID] = make(map[string]garage.BucketPermissions)
	}
	cur := g.perms[bucketID][keyID]
	cur.Read = cur.Read || allow.Read
	cur.Write = cur.Write || allow.Write
	cur.Owner = cur.Owner || allow.Owner
	g.perms[bucketID][keyID] = cur
	return nil
}

func (g *envtestGarage) DenyBucketKey(_ context.Context, bucketID, keyID string, deny garage.BucketPermissions) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.buckets[bucketID]; !ok {
		return garage.ErrNoSuchBucket
	}
	if _, ok := g.keys[keyID]; !ok {
		return garage.ErrNoSuchAccessKey
	}
	if g.perms[bucketID] == nil {
		return nil
	}
	cur := g.perms[bucketID][keyID]
	if deny.Read {
		cur.Read = false
	}
	if deny.Write {
		cur.Write = false
	}
	if deny.Owner {
		cur.Owner = false
	}
	if !cur.Read && !cur.Write && !cur.Owner {
		delete(g.perms[bucketID], keyID)
	} else {
		g.perms[bucketID][keyID] = cur
	}
	return nil
}

func cloneLayout(l garage.ClusterLayout) garage.ClusterLayout {
	out := l
	out.Roles = make([]garage.LayoutRole, len(l.Roles))
	for i, r := range l.Roles {
		rc := r
		rc.Tags = slices.Clone(r.Tags)
		if r.Capacity != nil {
			v := *r.Capacity
			rc.Capacity = &v
		}
		out.Roles[i] = rc
	}
	out.StagedRoleChanges = make([]garage.LayoutRoleChange, len(l.StagedRoleChanges))
	for i, ch := range l.StagedRoleChanges {
		cc := ch
		cc.Tags = slices.Clone(ch.Tags)
		if ch.Capacity != nil {
			v := *ch.Capacity
			cc.Capacity = &v
		}
		out.StagedRoleChanges[i] = cc
	}
	return out
}

func applyStagedLayout(cur garage.ClusterLayout) garage.ClusterLayout {
	next := cloneLayout(cur)
	next.Version++
	for _, ch := range cur.StagedRoleChanges {
		next.Roles = slices.DeleteFunc(next.Roles, func(r garage.LayoutRole) bool { return r.ID == ch.ID })
		if !ch.Remove {
			var capPtr *uint64
			if ch.Capacity != nil {
				v := *ch.Capacity
				capPtr = &v
			}
			next.Roles = append(next.Roles, garage.LayoutRole{
				ID:       ch.ID,
				Zone:     ch.Zone,
				Tags:     slices.Clone(ch.Tags),
				Capacity: capPtr,
			})
		}
	}
	next.StagedRoleChanges = nil
	return next
}

func (g *envtestGarage) GetClusterStatus(_ context.Context) (garage.ClusterStatus, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var role *garage.LayoutRole
	for i := range g.layout.Roles {
		if g.layout.Roles[i].ID == envtestNodeID {
			r := g.layout.Roles[i]
			r.Tags = slices.Clone(r.Tags)
			if r.Capacity != nil {
				v := *r.Capacity
				r.Capacity = &v
			}
			role = &r
			break
		}
	}
	return garage.ClusterStatus{
		LayoutVersion: g.layout.Version,
		Nodes: []garage.Node{
			{ID: envtestNodeID, IsUp: true, Role: role},
		},
	}, nil
}

func (g *envtestGarage) GetClusterLayout(_ context.Context) (garage.ClusterLayout, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return cloneLayout(g.layout), nil
}

func (g *envtestGarage) UpdateClusterLayout(_ context.Context, req garage.LayoutUpdateRequest) (garage.ClusterLayout, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, ch := range req.Roles {
		g.layout.StagedRoleChanges = slices.DeleteFunc(g.layout.StagedRoleChanges, func(existing garage.LayoutRoleChange) bool {
			return existing.ID == ch.ID
		})
		cc := ch
		cc.Tags = slices.Clone(ch.Tags)
		if ch.Capacity != nil {
			v := *ch.Capacity
			cc.Capacity = &v
		}
		g.layout.StagedRoleChanges = append(g.layout.StagedRoleChanges, cc)
	}
	return cloneLayout(g.layout), nil
}

func (g *envtestGarage) PreviewClusterLayoutChanges(_ context.Context) (garage.LayoutPreview, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	preview := applyStagedLayout(g.layout)
	return garage.LayoutPreview{NewLayout: &preview}, nil
}

func (g *envtestGarage) ApplyClusterLayout(_ context.Context, version int64) (garage.ApplyLayoutResult, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if uint64(version) != g.layout.Version+1 {
		return garage.ApplyLayoutResult{}, garage.ErrLayoutApplyRejected
	}
	g.layout = applyStagedLayout(g.layout)
	return garage.ApplyLayoutResult{Layout: cloneLayout(g.layout)}, nil
}
