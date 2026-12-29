package controller

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	layoutdomain "github.com/artisanslopware/garage-controller/internal/layout"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

func normalizeBucketQuotas(quotas *v1alpha1.GarageBucketQuotas) (garage.BucketQuotas, error) {
	if quotas == nil {
		return garage.BucketQuotas{}, nil
	}
	var desired garage.BucketQuotas
	if quotas.MaxSize != nil {
		bytes, err := layoutdomain.QuantityBytes(quotas.MaxSize)
		if err != nil {
			return garage.BucketQuotas{}, fmt.Errorf("invalid quotas.maxSize: %w", err)
		}
		value := uint64(bytes)
		desired.MaxSize = &value
	}
	if quotas.MaxObjects != nil {
		if *quotas.MaxObjects < 0 {
			return garage.BucketQuotas{}, fmt.Errorf("invalid quotas.maxObjects %d: must be non-negative", *quotas.MaxObjects)
		}
		value := uint64(*quotas.MaxObjects)
		desired.MaxObjects = &value
	}
	return desired, nil
}

func bucketQuotasEqual(a, b garage.BucketQuotas) bool {
	return ptr.Equal(a.MaxSize, b.MaxSize) && ptr.Equal(a.MaxObjects, b.MaxObjects)
}

func normalizeBucketWebsiteAccess(spec *v1alpha1.GarageBucketWebsiteAccess) (garage.BucketWebsiteAccess, error) {
	if spec == nil || !spec.Enabled {
		if spec != nil && (spec.IndexDocument != "" || spec.ErrorDocument != "" || len(spec.RoutingRules) > 0) {
			return garage.BucketWebsiteAccess{}, errors.New("indexDocument, errorDocument, and routingRules must not be set when websiteAccess is disabled")
		}
		return garage.BucketWebsiteAccess{Enabled: false}, nil
	}
	if spec.IndexDocument == "" {
		return garage.BucketWebsiteAccess{}, errors.New("indexDocument is required when websiteAccess is enabled")
	}
	indexDoc := spec.IndexDocument
	var errorDoc *string
	if spec.ErrorDocument != "" {
		copied := spec.ErrorDocument
		errorDoc = &copied
	}
	rules := make([]garage.BucketWebsiteRoutingRule, 0, len(spec.RoutingRules))
	for i, rule := range spec.RoutingRules {
		if rule.Redirect.ReplaceKeyPrefixWith != nil && rule.Redirect.ReplaceKeyWith != nil {
			return garage.BucketWebsiteAccess{}, fmt.Errorf("websiteAccess.routingRules[%d]: replaceKeyPrefixWith and replaceKeyWith cannot both be set", i)
		}
		var cond *garage.BucketWebsiteCondition
		if rule.Condition != nil && (rule.Condition.HTTPErrorCodeReturnedEquals != nil || rule.Condition.KeyPrefixEquals != nil) {
			cond = &garage.BucketWebsiteCondition{
				HTTPErrorCodeReturnedEquals: copyPtr(rule.Condition.HTTPErrorCodeReturnedEquals),
				KeyPrefixEquals:             copyPtr(rule.Condition.KeyPrefixEquals),
			}
		}
		rules = append(rules, garage.BucketWebsiteRoutingRule{
			Condition: cond,
			Redirect: garage.BucketWebsiteRedirect{
				HostName:             rule.Redirect.HostName,
				Protocol:             rule.Redirect.Protocol,
				HTTPRedirectCode:     copyPtr(rule.Redirect.HTTPRedirectCode),
				ReplaceKeyPrefixWith: copyPtr(rule.Redirect.ReplaceKeyPrefixWith),
				ReplaceKeyWith:       copyPtr(rule.Redirect.ReplaceKeyWith),
			},
		})
	}
	return garage.BucketWebsiteAccess{
		Enabled:       true,
		IndexDocument: &indexDoc,
		ErrorDocument: errorDoc,
		RoutingRules:  &rules,
	}, nil
}

func bucketWebsiteEqual(observed garage.Bucket, desired garage.BucketWebsiteAccess) bool {
	if !desired.Enabled {
		return !observed.WebsiteAccess
	}
	if !observed.WebsiteAccess || observed.WebsiteConfig == nil {
		return false
	}
	if observed.WebsiteConfig.IndexDocument != ptr.Deref(desired.IndexDocument, "") {
		return false
	}
	if !ptr.Equal(observed.WebsiteConfig.ErrorDocument, desired.ErrorDocument) {
		return false
	}
	var desiredRules []garage.BucketWebsiteRoutingRule
	if desired.RoutingRules != nil {
		desiredRules = *desired.RoutingRules
	}
	return routingRulesEqual(observed.WebsiteConfig.RoutingRules, desiredRules)
}

func routingRulesEqual(a, b []garage.BucketWebsiteRoutingRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !websiteConditionEqual(a[i].Condition, b[i].Condition) {
			return false
		}
		ra, rb := a[i].Redirect, b[i].Redirect
		if ra.HostName != rb.HostName ||
			ra.Protocol != rb.Protocol ||
			ptr.Deref(ra.HTTPRedirectCode, 302) != ptr.Deref(rb.HTTPRedirectCode, 302) ||
			!ptr.Equal(ra.ReplaceKeyPrefixWith, rb.ReplaceKeyPrefixWith) ||
			!ptr.Equal(ra.ReplaceKeyWith, rb.ReplaceKeyWith) {
			return false
		}
	}
	return true
}

func websiteConditionEqual(a, b *garage.BucketWebsiteCondition) bool {
	if a != nil && a.HTTPErrorCodeReturnedEquals == nil && a.KeyPrefixEquals == nil {
		a = nil
	}
	if b != nil && b.HTTPErrorCodeReturnedEquals == nil && b.KeyPrefixEquals == nil {
		b = nil
	}
	if a == nil || b == nil {
		return a == b
	}
	return ptr.Equal(a.HTTPErrorCodeReturnedEquals, b.HTTPErrorCodeReturnedEquals) &&
		ptr.Equal(a.KeyPrefixEquals, b.KeyPrefixEquals)
}

func normalizeBucketCORSRules(specs []v1alpha1.GarageBucketCORSRule) ([]garage.BucketCORSRule, error) {
	rules := make([]garage.BucketCORSRule, 0, len(specs))
	for i, spec := range specs {
		if len(spec.AllowedOrigins) == 0 {
			return nil, fmt.Errorf("corsRules[%d]: allowedOrigins must not be empty", i)
		}
		if len(spec.AllowedMethods) == 0 {
			return nil, fmt.Errorf("corsRules[%d]: allowedMethods must not be empty", i)
		}
		if spec.MaxAgeSeconds != nil && *spec.MaxAgeSeconds < 0 {
			return nil, fmt.Errorf("corsRules[%d]: maxAgeSeconds must be non-negative", i)
		}
		rules = append(rules, garage.BucketCORSRule{
			ID:             spec.ID,
			MaxAgeSeconds:  copyPtr(spec.MaxAgeSeconds),
			AllowedOrigins: slices.Clone(spec.AllowedOrigins),
			AllowedMethods: slices.Clone(spec.AllowedMethods),
			AllowedHeaders: slices.Clone(spec.AllowedHeaders),
			ExposeHeaders:  slices.Clone(spec.ExposeHeaders),
		})
	}
	return rules, nil
}

func bucketCORSRulesEqual(a, b []garage.BucketCORSRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID ||
			!ptr.Equal(a[i].MaxAgeSeconds, b[i].MaxAgeSeconds) ||
			!slices.Equal(a[i].AllowedOrigins, b[i].AllowedOrigins) ||
			!slices.Equal(a[i].AllowedMethods, b[i].AllowedMethods) ||
			!slices.Equal(a[i].AllowedHeaders, b[i].AllowedHeaders) ||
			!slices.Equal(a[i].ExposeHeaders, b[i].ExposeHeaders) {
			return false
		}
	}
	return true
}

func normalizeBucketLifecycleRules(specs []v1alpha1.GarageBucketLifecycleRule) ([]garage.BucketLifecycleRule, error) {
	rules := make([]garage.BucketLifecycleRule, 0, len(specs))
	for i, spec := range specs {
		if spec.Expiration == nil && spec.AbortIncompleteMultipartUpload == nil {
			return nil, fmt.Errorf("lifecycleRules[%d]: at least one of expiration or abortIncompleteMultipartUpload must be set", i)
		}
		if spec.AbortIncompleteMultipartUpload != nil &&
			(spec.Filter.ObjectSizeGreaterThan != nil || spec.Filter.ObjectSizeLessThan != nil) {
			return nil, fmt.Errorf("lifecycleRules[%d]: filter object size constraints cannot be combined with abortIncompleteMultipartUpload", i)
		}
		var filter *garage.BucketLifecycleFilter
		hasScopedFilter := spec.Filter.Prefix != nil || spec.Filter.ObjectSizeGreaterThan != nil || spec.Filter.ObjectSizeLessThan != nil
		if spec.Filter.MatchAll {
			if hasScopedFilter {
				return nil, fmt.Errorf("lifecycleRules[%d]: filter.matchAll cannot be combined with prefix or object size filters", i)
			}
		} else {
			if !hasScopedFilter {
				return nil, fmt.Errorf("lifecycleRules[%d]: filter must set matchAll: true or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan", i)
			}
			if spec.Filter.Prefix != nil && *spec.Filter.Prefix == "" {
				return nil, fmt.Errorf("lifecycleRules[%d]: filter.prefix must not be empty; use matchAll: true to match all objects", i)
			}
			var sizeGT, sizeLT *int64
			if spec.Filter.ObjectSizeGreaterThan != nil {
				bytes, err := parseLifecycleSizeQuantity(*spec.Filter.ObjectSizeGreaterThan)
				if err != nil {
					return nil, fmt.Errorf("lifecycleRules[%d]: invalid filter.objectSizeGreaterThan: %w", i, err)
				}
				sizeGT = &bytes
			}
			if spec.Filter.ObjectSizeLessThan != nil {
				bytes, err := parseLifecycleSizeQuantity(*spec.Filter.ObjectSizeLessThan)
				if err != nil {
					return nil, fmt.Errorf("lifecycleRules[%d]: invalid filter.objectSizeLessThan: %w", i, err)
				}
				sizeLT = &bytes
			}
			if sizeGT != nil && sizeLT != nil && *sizeGT >= *sizeLT {
				return nil, fmt.Errorf("lifecycleRules[%d]: filter.objectSizeGreaterThan must be less than filter.objectSizeLessThan", i)
			}
			filter = &garage.BucketLifecycleFilter{
				Prefix:                copyPtr(spec.Filter.Prefix),
				ObjectSizeGreaterThan: sizeGT,
				ObjectSizeLessThan:    sizeLT,
			}
		}
		var expiration *garage.BucketLifecycleExpiration
		if spec.Expiration != nil {
			hasDays := spec.Expiration.Days != nil
			hasDate := spec.Expiration.Date != ""
			if hasDays == hasDate {
				return nil, fmt.Errorf("lifecycleRules[%d]: expiration must set exactly one of days or date", i)
			}
			if hasDays {
				if *spec.Expiration.Days < 1 {
					return nil, fmt.Errorf("lifecycleRules[%d]: expiration.days must be at least 1", i)
				}
				days := int64(*spec.Expiration.Days)
				expiration = &garage.BucketLifecycleExpiration{Days: &days}
			} else {
				if err := validateLifecycleDate(spec.Expiration.Date); err != nil {
					return nil, fmt.Errorf("lifecycleRules[%d]: invalid expiration.date %q: %w", i, spec.Expiration.Date, err)
				}
				expiration = &garage.BucketLifecycleExpiration{Date: spec.Expiration.Date}
			}
		}
		var abortMPU *garage.BucketLifecycleAbortIncompleteMPU
		if spec.AbortIncompleteMultipartUpload != nil {
			if spec.AbortIncompleteMultipartUpload.DaysAfterInitiation < 1 {
				return nil, fmt.Errorf("lifecycleRules[%d]: abortIncompleteMultipartUpload.daysAfterInitiation must be at least 1", i)
			}
			abortMPU = &garage.BucketLifecycleAbortIncompleteMPU{
				DaysAfterInitiation: int64(spec.AbortIncompleteMultipartUpload.DaysAfterInitiation),
			}
		}
		rules = append(rules, garage.BucketLifecycleRule{
			ID:                             spec.ID,
			Enabled:                        spec.Enabled,
			Filter:                         filter,
			Expiration:                     expiration,
			AbortIncompleteMultipartUpload: abortMPU,
		})
	}
	return rules, nil
}

func parseLifecycleSizeQuantity(raw string) (int64, error) {
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return 0, fmt.Errorf("parse quantity %q: %w", raw, err)
	}
	return layoutdomain.QuantityBytes(&q)
}

func validateLifecycleDate(value string) error {
	switch {
	case len(value) == len("2006-01-02"):
		if _, err := time.Parse("2006-01-02", value); err == nil {
			return nil
		}
	case len(value) == len("2006-01-02T00:00:00Z") && strings.HasSuffix(value, "T00:00:00Z"):
		if _, err := time.Parse("2006-01-02T15:04:05Z", value); err == nil {
			return nil
		}
	}
	return errors.New("must be YYYY-MM-DD or YYYY-MM-DDT00:00:00Z")
}

func bucketLifecycleRulesEqual(a, b []garage.BucketLifecycleRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID ||
			a[i].Enabled != b[i].Enabled ||
			!lifecycleFilterEqual(a[i].Filter, b[i].Filter) ||
			!lifecycleExpirationEqual(a[i].Expiration, b[i].Expiration) ||
			!lifecycleAbortMPUEqual(a[i].AbortIncompleteMultipartUpload, b[i].AbortIncompleteMultipartUpload) {
			return false
		}
	}
	return true
}

func lifecycleFilterEqual(a, b *garage.BucketLifecycleFilter) bool {
	if a != nil && a.Prefix == nil && a.ObjectSizeGreaterThan == nil && a.ObjectSizeLessThan == nil {
		a = nil
	}
	if b != nil && b.Prefix == nil && b.ObjectSizeGreaterThan == nil && b.ObjectSizeLessThan == nil {
		b = nil
	}
	if a == nil || b == nil {
		return a == b
	}
	return ptr.Equal(a.Prefix, b.Prefix) &&
		ptr.Equal(a.ObjectSizeGreaterThan, b.ObjectSizeGreaterThan) &&
		ptr.Equal(a.ObjectSizeLessThan, b.ObjectSizeLessThan)
}

func lifecycleExpirationEqual(a, b *garage.BucketLifecycleExpiration) bool {
	if a == nil || b == nil {
		return a == b
	}
	return ptr.Equal(a.Days, b.Days) && a.Date == b.Date
}

func lifecycleAbortMPUEqual(a, b *garage.BucketLifecycleAbortIncompleteMPU) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.DaysAfterInitiation == b.DaysAfterInitiation
}

func copyPtr[T any](v *T) *T {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}
