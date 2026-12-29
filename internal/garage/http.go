// Package garage provides the narrow Garage Admin API surface used by reconciliation.
package garage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// RequestOutcome classifies the terminal outcome of a Garage Admin API HTTP call.
type RequestOutcome string

// RequestOutcome values classify completed Garage Admin API HTTP requests.
const (
	OutcomeOK               RequestOutcome = "ok"
	OutcomeAuthError        RequestOutcome = "auth_error"
	OutcomeNotFound         RequestOutcome = "not_found"
	OutcomeClientError      RequestOutcome = "client_error"
	OutcomeServerError      RequestOutcome = "server_error"
	OutcomeUnexpectedStatus RequestOutcome = "unexpected_status"
	OutcomeDecodeError      RequestOutcome = "decode_error"
	OutcomeTransportError   RequestOutcome = "transport_error"
)

// RequestObservation records the outcome and duration of a Garage Admin API HTTP call.
type RequestObservation struct {
	Operation string
	Outcome   RequestOutcome
	Duration  time.Duration
}

// RequestObserver receives completed Garage Admin API HTTP request observations.
type RequestObserver func(RequestObservation)

// HTTPClientOption configures optional HTTPClient behavior at construction time.
type HTTPClientOption func(*HTTPClient)

// WithRequestObserver configures an observer called once per completed Admin API HTTP call.
func WithRequestObserver(observer RequestObserver) HTTPClientOption {
	return func(c *HTTPClient) {
		c.observer = observer
	}
}

// HTTPClient implements Garage Admin API v2 operations over HTTP.
type HTTPClient struct {
	baseURL          *url.URL
	token            string
	httpClient       *http.Client
	maxResponseBytes int64
	observer         RequestObserver
}

// ErrResponseTooLarge indicates that a Garage API response exceeded the client's size bound.
var ErrResponseTooLarge = errors.New("garage API response exceeded size limit")

// APIError reports a sanitized non-success response from Garage's Admin API.
type APIError struct {
	StatusCode int
	Status     string
	Code       string
	// Definitive reports that the response was identified as a Garage rejection rather than an intermediary failure.
	Definitive bool
}

const (
	defaultHTTPTimeout       = 15 * time.Second
	maxAPIErrorBodyLength    = 32 * 1024
	maxAPIResponseBodyLength = 4 << 20
	maxEndpointLength        = 2048
	invalidEndpointDetail    = "must be an HTTP or HTTPS URL with a valid host, optional port, and no credentials, query, or fragment"
)

// Error implements error.
func (e *APIError) Error() string {
	status := e.Status
	if status == "" && e.StatusCode > 0 {
		status = formatHTTPStatus(e.StatusCode)
	}
	switch {
	case status != "" && e.Code != "":
		return fmt.Sprintf("garage API returned %s (%s)", status, e.Code)
	case status != "":
		return fmt.Sprintf("garage API returned %s", status)
	case e.Code != "":
		return fmt.Sprintf("garage API returned %s", e.Code)
	default:
		return "garage API request failed"
	}
}

// ErrorDetail returns a sanitized diagnostic summary for a Garage API error.
func ErrorDetail(err error) string {
	if err == nil {
		return ""
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.Error()
	}
	return err.Error()
}

func formatHTTPStatus(statusCode int) string {
	if statusCode <= 0 {
		return ""
	}
	if text := http.StatusText(statusCode); text != "" {
		return fmt.Sprintf("%d %s", statusCode, text)
	}
	return strconv.Itoa(statusCode)
}

func isIntermediaryHTTPStatus(statusCode int) bool {
	return statusCode == http.StatusBadGateway ||
		statusCode == http.StatusServiceUnavailable ||
		statusCode == http.StatusGatewayTimeout
}

func sanitizeErrorCode(code string) string {
	switch code {
	case "AccessDenied",
		"BadRequest",
		"BucketAlreadyExists",
		"BucketNotEmpty",
		"Forbidden",
		"InternalError",
		"InvalidBucketName",
		"InvalidRequest",
		"KeyAlreadyExists",
		"MethodNotAllowed",
		"NoSuchAccessKey",
		"NoSuchAdminToken",
		"NoSuchBucket",
		"NotFound",
		"Unauthorized":
		return code
	default:
		return ""
	}
}

func newAPIError(statusCode int, rawCode string) *APIError {
	code := sanitizeErrorCode(rawCode)
	definitive := code != "" && !isIntermediaryHTTPStatus(statusCode)
	if !definitive {
		code = ""
	}
	return &APIError{
		StatusCode: statusCode,
		Status:     formatHTTPStatus(statusCode),
		Code:       code,
		Definitive: definitive,
	}
}

// NewHTTPClient creates an HTTPClient for Garage's Admin API v2.
func NewHTTPClient(endpoint, token string, httpClient *http.Client, opts ...HTTPClientOption) (*HTTPClient, error) {
	bind, err := NewHTTPClientFactory(endpoint, httpClient, opts...)
	if err != nil {
		return nil, err
	}
	return bind(token)
}

// ParseEndpointURL validates an HTTP or HTTPS endpoint URL with optional path prefix and without echoing raw input in errors.
func ParseEndpointURL(raw string) (*url.URL, error) {
	if raw == "" || len(raw) > maxEndpointLength {
		return nil, errors.New(invalidEndpointDetail)
	}
	for i := range len(raw) {
		if raw[i] <= 0x20 || raw[i] >= 0x7f {
			return nil, errors.New(invalidEndpointDetail)
		}
	}
	if strings.ContainsAny(raw, "?#%") {
		return nil, errors.New(invalidEndpointDetail)
	}
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Opaque != "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New(invalidEndpointDetail)
	}
	host := parsed.Hostname()
	if host == "" || strings.HasSuffix(parsed.Host, ":") {
		return nil, errors.New(invalidEndpointDetail)
	}
	if net.ParseIP(host) == nil && !isDNS1123Subdomain(strings.ToLower(host)) {
		return nil, errors.New(invalidEndpointDetail)
	}
	if port := parsed.Port(); port != "" {
		if port[0] == '0' {
			return nil, errors.New(invalidEndpointDetail)
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, errors.New(invalidEndpointDetail)
		}
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawPath = ""
	if parsed.EscapedPath() != parsed.Path {
		return nil, errors.New(invalidEndpointDetail)
	}
	return parsed, nil
}

func isDNS1123Subdomain(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		if !isLowerAlnum(label[0]) || !isLowerAlnum(label[len(label)-1]) {
			return false
		}
		for i := 1; i < len(label)-1; i++ {
			if !isLowerAlnum(label[i]) && label[i] != '-' {
				return false
			}
		}
	}
	return true
}

func isLowerAlnum(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')
}

// NewHTTPClientFactory validates the endpoint before bootstrap can provision a credential.
func NewHTTPClientFactory(endpoint string, httpClient *http.Client, opts ...HTTPClientOption) (func(string) (*HTTPClient, error), error) {
	baseURL, err := ParseEndpointURL(endpoint)
	if err != nil {
		return nil, fmt.Errorf("invalid Garage Admin API endpoint: %w", err)
	}
	client := http.Client{Timeout: defaultHTTPTimeout}
	if httpClient != nil {
		client = *httpClient
		if client.Timeout == 0 {
			client.Timeout = defaultHTTPTimeout
		}
	}
	// Redirects can replay mutations or forward credentials to a different endpoint.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	appliedOpts := slices.Clone(opts)

	return func(token string) (*HTTPClient, error) {
		if token == "" {
			return nil, fmt.Errorf("garage Admin API token is required")
		}
		out := &HTTPClient{
			baseURL:          baseURL,
			token:            token,
			httpClient:       &client,
			maxResponseBytes: maxAPIResponseBodyLength,
		}
		for _, opt := range appliedOpts {
			if opt != nil {
				opt(out)
			}
		}
		return out, nil
	}, nil
}

func (c *HTTPClient) doJSON(
	ctx context.Context,
	method string,
	path string,
	query url.Values,
	requestBody any,
	responseBody any,
) error {
	_, err := c.doJSONRequest(ctx, method, path, query, requestBody, responseBody)
	return err
}

func (c *HTTPClient) doJSONRequest(
	ctx context.Context,
	method string,
	path string,
	query url.Values,
	requestBody any,
	responseBody any,
) (string, error) {
	var body io.Reader
	if requestBody != nil {
		var encoded bytes.Buffer
		if err := json.NewEncoder(&encoded).Encode(requestBody); err != nil {
			return "", fmt.Errorf("encode garage API request: %w", err)
		}
		body = &encoded
	}

	requestURL := *c.baseURL
	requestURL.Path = requestURL.Path + path
	requestURL.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, method, requestURL.String(), body)
	if err != nil {
		return "", fmt.Errorf("create garage API request: %w", err)
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+c.token)
	if requestBody != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	outcome := OutcomeTransportError
	if c.observer != nil {
		start := time.Now()
		operation := strings.TrimPrefix(path, "/v2/")
		if operation == "" {
			operation = "unknown"
		}
		defer func() {
			c.observer(RequestObservation{
				Operation: operation,
				Outcome:   outcome,
				Duration:  time.Since(start),
			})
		}()
	}

	response, err := c.httpClient.Do(request)
	if err != nil {
		return "", fmt.Errorf("send garage API request: %w", err)
	}
	defer func() {
		_ = response.Body.Close()
	}()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		errorBody, readErr := io.ReadAll(io.LimitReader(response.Body, maxAPIErrorBodyLength+1))
		if readErr != nil {
			outcome = OutcomeTransportError
			return "", fmt.Errorf("read garage API error response: %w", readErr)
		}
		outcome = classifyHTTPStatusOutcome(response.StatusCode)
		truncated := len(errorBody) > maxAPIErrorBodyLength
		var structured struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		// Never classify a truncated error body as a confirmed domain outcome.
		if !truncated {
			if err := json.Unmarshal(errorBody, &structured); err != nil {
				structured.Code, structured.Message = "", ""
			}
		}
		// Retain only canonical HTTP status and allowlisted Garage error codes so arbitrary upstream content cannot leak credentials.
		apiErr := newAPIError(response.StatusCode, structured.Code)
		if !apiErr.Definitive {
			structured.Message = ""
		}
		return structured.Message, apiErr
	}
	if responseBody == nil || response.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxAPIErrorBodyLength))
		outcome = OutcomeOK
		return "", nil
	}

	limit := c.maxResponseBytes
	payload, readErr := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if readErr != nil {
		outcome = OutcomeTransportError
		return "", fmt.Errorf("read garage API response: %w", readErr)
	}
	if int64(len(payload)) > limit {
		outcome = OutcomeDecodeError
		return "", fmt.Errorf("%w (%d bytes)", ErrResponseTooLarge, limit)
	}
	if err := json.Unmarshal(payload, responseBody); err != nil {
		outcome = OutcomeDecodeError
		return "", fmt.Errorf("decode garage API response: %w", err)
	}
	outcome = OutcomeOK
	return "", nil
}

func classifyHTTPStatusOutcome(statusCode int) RequestOutcome {
	switch {
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		return OutcomeAuthError
	case statusCode == http.StatusNotFound:
		return OutcomeNotFound
	case statusCode >= http.StatusBadRequest && statusCode < http.StatusInternalServerError:
		return OutcomeClientError
	case statusCode >= http.StatusInternalServerError && statusCode <= 599:
		return OutcomeServerError
	default:
		return OutcomeUnexpectedStatus
	}
}
