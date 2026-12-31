package fleet

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Jobs accesses one app and subject using its backend grant.
type Jobs struct{ c *client }

// NewJobs uses a dedicated job token. A nil HTTP client selects a 30s timeout.
// Redirects are disabled even when a custom client is supplied.
func NewJobs(baseURL, token string, httpClient *http.Client) (*Jobs, error) {
	c, err := newClient(baseURL, token, httpClient)
	if err != nil {
		return nil, err
	}
	return &Jobs{c}, nil
}

var requestKeyPattern = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")

// Create returns created=false on an idempotent replay. Use the same key and
// prompt to recover after an ambiguous transport failure.
func (j *Jobs) Create(ctx context.Context, requestKey, prompt string) (job Job, created bool, err error) {
	return j.create(ctx, requestKey, prompt, nil)
}

// CreateFor is Create for one end user of the caller: Fleet names user, an
// opaque ID, to the model gateway with every request of the job. The same key
// for another user is a conflict. It needs a Fleet that knows the field.
func (j *Jobs) CreateFor(ctx context.Context, user, requestKey, prompt string) (job Job, created bool, err error) {
	if !requestKeyPattern.MatchString(user) {
		return Job{}, false, errors.New("fleet: invalid user")
	}
	return j.create(ctx, requestKey, prompt, map[string]string{"user": user})
}

func (j *Jobs) create(ctx context.Context, requestKey, prompt string, extra map[string]string) (job Job, created bool, err error) {
	if !requestKeyPattern.MatchString(requestKey) || !utf8.ValidString(prompt) || strings.TrimSpace(prompt) == "" || len(prompt) > 16<<10 || strings.ContainsRune(prompt, 0) {
		return Job{}, false, errors.New("fleet: invalid request key or prompt")
	}
	body := map[string]string{"requestKey": requestKey, "prompt": prompt}
	maps.Copy(body, extra)
	err = j.c.do(ctx, http.MethodPost, []string{"v1", "jobs"}, nil, body, &job, http.StatusOK, &created)
	return
}

// Get returns current status, version and, when available, the final result.
func (j *Jobs) Get(ctx context.Context, id string) (Job, error) {
	return get[Job](ctx, j.c, nil, "v1", "jobs", id)
}

// Events returns transitions strictly after the sequence number, starting at zero.
func (j *Jobs) Events(ctx context.Context, id string, after int) ([]JobEvent, error) {
	if after < 0 {
		return nil, errors.New("fleet: negative job cursor")
	}
	out, err := get[struct{ Events []JobEvent }](ctx, j.c, url.Values{"after": {strconv.Itoa(after)}}, "v1", "jobs", id, "events")
	return out.Events, err
}

// Cancel returns cancelling=true if cancellation is still in progress.
// Continue reading Get until Job.Terminal reports true.
func (j *Jobs) Cancel(ctx context.Context, id string) (job Job, cancelling bool, err error) {
	err = j.c.do(ctx, http.MethodDelete, []string{"v1", "jobs", id}, nil, nil, &job, http.StatusOK, &cancelling)
	return
}

// Terminal includes unknown, which requires checking for external effects
// before submitting another job.
func (j Job) Terminal() bool {
	switch j.Status {
	case "succeeded", "failed", "cancelled", "unknown":
		return true
	default:
		return false
	}
}
