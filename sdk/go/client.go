// Package fleet provides separate HTTP clients for Fleet administrators and
// trusted backends with a scoped jobs grant.
package fleet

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
	"strings"
	"time"
)

const maxResponseBytes = 16 << 20

// Error reports an unexpected HTTP status. Jobs normally omit the message.
type Error struct {
	StatusCode int
	Message    string
}

func (e *Error) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("fleet: HTTP %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("fleet: HTTP %d", e.StatusCode)
}

type client struct {
	base  string
	token string
	http  *http.Client
}

func newClient(baseURL, token string, transport *http.Client) (*client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(baseURL, "?#") {
		return nil, errors.New("fleet: invalid base URL")
	}
	local := strings.EqualFold(u.Hostname(), "localhost") || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && (!local || u.Scheme != "http") {
		return nil, errors.New("fleet: require HTTPS or loopback HTTP")
	}
	if token == "" || strings.IndexFunc(token, func(r rune) bool { return r <= ' ' || r > '~' }) >= 0 {
		return nil, errors.New("fleet: invalid bearer token")
	}
	h := http.Client{Timeout: 30 * time.Second}
	if transport != nil {
		h = *transport
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client{base: strings.TrimRight(u.String(), "/"), token: token, http: &h}, nil
}

// do expects the exact response status for the operation. For Jobs, 202 is
// also accepted when the caller needs to distinguish it from 200.
func (c *client) do(ctx context.Context, method string, path []string, query url.Values, body, out any, expected int, accepted *bool) error {
	var endpoint strings.Builder
	endpoint.WriteString(c.base)
	for _, part := range path {
		if strings.TrimSpace(part) == "" || part == "." || part == ".." || strings.ContainsAny(part, "/\\\x00") {
			return errors.New("fleet: invalid path segment")
		}
		endpoint.WriteString("/" + url.PathEscape(part))
	}
	if len(query) > 0 {
		endpoint.WriteString("?" + query.Encode())
	}
	var payload io.Reader
	if body != nil {
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(body); err != nil {
			return err
		}
		if b.Len() > 64<<10 {
			return errors.New("fleet: request exceeds 64 KiB")
		}
		payload = &b
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), payload)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != expected && (accepted == nil || resp.StatusCode != http.StatusAccepted) {
		var detail struct{ Error string }
		_ = json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&detail)
		return &Error{StatusCode: resp.StatusCode, Message: strings.ReplaceAll(detail.Error, c.token, "[redacted]")}
	}
	if out == nil {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponseBytes {
		return errors.New("fleet: response exceeds 16 MiB")
	}
	if text, ok := out.(*string); ok {
		*text = string(data)
		return nil
	}
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("fleet: unexpected null response")
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("fleet: decode response: %w", err)
	}
	if accepted != nil {
		*accepted = resp.StatusCode == http.StatusAccepted
	}
	return nil
}

func get[T any](ctx context.Context, c *client, query url.Values, path ...string) (T, error) {
	var out T
	err := c.do(ctx, http.MethodGet, path, query, nil, &out, http.StatusOK, nil)
	return out, err
}
