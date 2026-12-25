package workflows

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ezgamehost/workflows-sdk-go/internal/jsonx"
	"github.com/ezgamehost/workflows-sdk-go/internal/protocol"
)

// DefaultBaseURL is the Workflows API.
const DefaultBaseURL = "https://workflows-api.ezghcloud.com"

// ClientOptions configures a Client for one project.
type ClientOptions struct {
	// APIKey is an EZGH API key (or another bearer credential) allowed the workflows actions the
	// client uses: run methods take an API key or a workflows:runs token; app and schedule methods
	// need workflows.apps.* or workflows.schedules.*. Omitted in an EZGH Kubernetes pod with pod
	// identity or on an EZGH compute instance with a Bot attached: the client then uses the Bot's
	// short-lived key from the pod identity agent or the metadata service.
	APIKey         string
	OrganizationID string
	ProjectID      string
	BaseURL        string       // default DefaultBaseURL
	HTTPClient     *http.Client // default: a client with a 70 s timeout
	// Retries is how many times a 429, a 503, a 409 idempotency_in_progress or a network error is
	// retried, after Retry-After, at most MaxRetryDelay (default 10 s). nil means the default, 3;
	// a pointer to 0 means none (new(0) in Go 1.26). Writes are resent with the same
	// Idempotency-Key.
	Retries       *int
	MaxRetryDelay time.Duration
}

// Client calls the Workflows API for one project: apps, runs, callbacks and schedules. Its API
// key never appears when the client is printed, logged or marshalled.
type Client struct {
	cred     credential
	base     string
	httpc    *http.Client
	retries  int
	maxDelay time.Duration
}

func (c Client) String() string               { return "workflows.Client{" + c.base + "}" }
func (c Client) Format(f fmt.State, _ rune)   { _, _ = io.WriteString(f, c.String()) }
func (c Client) GoString() string             { return c.String() }
func (c Client) LogValue() slog.Value         { return slog.StringValue(c.String()) }
func (c Client) MarshalJSON() ([]byte, error) { return json.Marshal(map[string]string{"base": c.base}) }

// NewClient checks the options and returns a client.
func NewClient(o ClientOptions) (*Client, error) {
	cred, ok := newCredential(o.APIKey)
	if !ok || o.OrganizationID == "" || o.ProjectID == "" {
		return nil, errors.New("workflows.NewClient needs APIKey, OrganizationID and ProjectID")
	}
	base := strings.TrimRight(o.BaseURL, "/")
	if base == "" {
		base = DefaultBaseURL
	}
	if _, err := url.Parse(base); err != nil {
		return nil, fmt.Errorf("workflows.NewClient: BaseURL: %w", err)
	}
	c := &Client{cred: cred, base: base + "/v1/organizations/" + url.PathEscape(o.OrganizationID) + "/projects/" + url.PathEscape(o.ProjectID),
		httpc: noRedirects(o.HTTPClient), retries: 3, maxDelay: 10 * time.Second}
	if o.Retries != nil {
		if *o.Retries < 0 {
			return nil, errors.New("workflows.NewClient: Retries is at least 0")
		}
		c.retries = *o.Retries
	}
	if o.MaxRetryDelay > 0 {
		c.maxDelay = o.MaxRetryDelay
	}

	return c, nil
}

// noRedirects is httpc (or a client with a 70 s timeout) that never follows a redirect: the
// API, workflows-live and callback URLs don't redirect, so a 3xx is an error answer, and a
// credential is never sent elsewhere. The caller's client isn't modified.
func noRedirects(httpc *http.Client) *http.Client {
	var c http.Client
	if httpc != nil {
		c = *httpc
	} else {
		c.Timeout = 70 * time.Second
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}

// APIError is an error answer from the Workflows API: the HTTP status and the platform's error
// code. Status 0 with Code "outcome_unknown": the request may or may not have taken effect (a
// network error on CreateApp or RotateSecret, which aren't resent).
type APIError struct {
	Status     int
	Code       string
	Message    string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	return fmt.Sprintf("workflows API %d %s: %s", e.Status, e.Code, e.Message)
}

func newKey() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// apiError reads the kit's {"error":{"code","message"}} (or a top-level code).
func apiError(res *http.Response, data []byte) *APIError {
	var eb struct {
		Code  string `json:"code"`
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(data, &eb)
	ae := &APIError{Status: res.StatusCode, Code: eb.Error.Code, Message: eb.Error.Message}
	if ae.Code == "" {
		ae.Code = eb.Code
	}
	if ae.Code == "" {
		ae.Code = "unknown"
	}
	if ae.Message == "" {
		ae.Message = http.StatusText(res.StatusCode)
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		ae.RetryAfter = time.Duration(s) * time.Second
	}
	return ae
}

type request struct {
	method, path string
	body         any
	key          string // Idempotency-Key for writes; default random
	noResend     bool   // a network error isn't resent: outcome_unknown
	header       http.Header
	out          any // nil, or a pointer to decode JSON into
}

// do sends one request, retrying 429, 503 and network errors with the same Idempotency-Key.
func (c *Client) do(ctx context.Context, r request) error {
	var payload []byte
	if r.body != nil {
		var err error
		if payload, err = jsonx.Marshal(r.body); err != nil {
			return err
		}
	}
	if r.method != http.MethodGet && r.key == "" {
		r.key = newKey()
	}
	reauth := false // an instance key the API refused is replaced once per call
	for attempt := 0; ; attempt++ {
		var body io.Reader
		if payload != nil {
			body = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, r.method, c.base+r.path, body)
		if err != nil {
			return err
		}
		key, err := c.cred.key(ctx)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Accept", "application/json")
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if r.method != http.MethodGet {
			req.Header.Set("Idempotency-Key", r.key)
		}
		for k, vs := range r.header {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		res, err := c.httpc.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if r.noResend {
				return &APIError{Status: 0, Code: "outcome_unknown", Message: "the request failed in transit (" + err.Error() + "), so it may have taken effect: a resend would return no secret. Check with GetApp, and rotate the app's secret if you didn't receive it"}
			}
			if attempt >= c.retries {
				return err
			}
			sleepCtx(ctx, min(c.maxDelay, 500*time.Millisecond<<min(attempt, 10)))
			continue
		}
		data, rerr := io.ReadAll(io.LimitReader(res.Body, 64<<20))
		res.Body.Close()
		if res.StatusCode/100 == 2 {
			if rerr != nil {
				return rerr
			}
			if r.out == nil || len(data) == 0 {
				return nil
			}
			if raw, ok := r.out.(*json.RawMessage); ok {
				*raw = append((*raw)[:0], data...)
				return nil
			}
			return json.Unmarshal(data, r.out)
		}
		ae := apiError(res, data)
		if res.StatusCode == http.StatusUnauthorized && !reauth && c.cred.refused(key) {
			reauth = true
			attempt--
			continue
		}
		if r.noResend && res.StatusCode == http.StatusServiceUnavailable {
			// A 503 may come after the request took effect: a resend would answer no secret.
			return &APIError{Status: 0, Code: "outcome_unknown", Message: "the API answered 503 (" + ae.Message + "), so the request may have taken effect: a resend would return no secret. Check with GetApp, and rotate the app's secret if you didn't receive it", RetryAfter: ae.RetryAfter}
		}
		inProgress := res.StatusCode == http.StatusConflict && ae.Code == "idempotency_in_progress"
		if (res.StatusCode != http.StatusTooManyRequests && res.StatusCode != http.StatusServiceUnavailable && !inProgress) || attempt >= c.retries {
			return ae
		}
		wait := ae.RetryAfter
		if wait == 0 {
			wait = time.Second
		}
		sleepCtx(ctx, min(c.maxDelay, wait))
		if ctx.Err() != nil {
			return ae
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

var pe = url.PathEscape

// App kinds, sync statuses and run statuses. They're open sets: a later API may add values.
const (
	AppKindPush = "push"
	AppKindPull = "pull"

	SyncStatusUnsynced = "unsynced"
	SyncStatusSynced   = "synced"
	SyncStatusFailed   = "failed"

	RunStatusRunning    = "running"
	RunStatusCancelling = "cancelling"
	RunStatusCompleted  = "completed"
	RunStatusFailed     = "failed"
	RunStatusCancelled  = "cancelled"
	RunStatusTimedOut   = "timedOut"
)

// App is a Workflows app.
type App struct {
	ID                   string        `json:"id"`
	Slug                 string        `json:"slug"`
	ResourceName         string        `json:"resourceName"`
	OrganizationID       string        `json:"organizationId"`
	ProjectID            string        `json:"projectId"`
	Name                 string        `json:"name"`
	Kind                 string        `json:"kind"`
	Endpoint             *string       `json:"endpoint"`
	SyncStatus           string        `json:"syncStatus"`
	Workflows            []AppWorkflow `json:"workflows"`
	MaxInvocationSeconds *int          `json:"maxInvocationSeconds"`
	ProtocolVersion      *string       `json:"protocolVersion"`
	SDK                  *SDKInfo      `json:"sdk"`
	Deployment           *string       `json:"deployment"`
	Health               string        `json:"health"`
	LastSyncAt           *string       `json:"lastSyncAt"`
	CreatedAt            string        `json:"createdAt"`
	UpdatedAt            string        `json:"updatedAt"`
	Queue                *string       `json:"queue,omitempty"`      // pull apps
	Partitions           *int          `json:"partitions,omitempty"` // pull apps
}

// AppWorkflow is a workflow an app serves, as its sync (or a worker's announcement) recorded it.
type AppWorkflow struct {
	Name      string       `json:"name"`
	Retry     *RetryPolicy `json:"retry,omitempty"`
	TimeoutMs int64        `json:"timeoutMs,omitempty"`
}

// SDKInfo names the SDK an app's sync reported.
type SDKInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// RunError is a run's or step's recorded failure, as the API reports it.
type RunError struct {
	Code    string          `json:"code"`
	Name    string          `json:"name"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
	Stack   string          `json:"stack,omitempty"`
	Cause   *RunError       `json:"cause,omitempty"`
}

func (e *RunError) Error() string { return e.Code + ": " + e.Message }

// AppWithSecret is a created app, or one whose secret was rotated. The signing secret is
// returned once: an Idempotency-Key replay answers nil.
type AppWithSecret struct {
	App           App     `json:"app"`
	SigningSecret *string `json:"signingSecret"`
}

// CreateAppOptions: Kind is "push" (default; Endpoint optional until sync) or "pull" (Queue,
// default "default", and Partitions, 1–32, default 4).
type CreateAppOptions struct {
	Kind           string
	Endpoint       string
	Queue          string
	Partitions     int
	IdempotencyKey string
}

// CreateApp creates an app and returns it with its signing secret, once. A network error isn't
// resent (a replay would answer no secret): it returns an *APIError with Code "outcome_unknown".
func (c *Client) CreateApp(ctx context.Context, name string, o CreateAppOptions) (*AppWithSecret, error) {
	kind := o.Kind
	if kind == "" {
		kind = AppKindPush
	}
	body := map[string]any{"name": name, "kind": kind}
	if o.Endpoint != "" {
		body["endpoint"] = o.Endpoint
	}
	if o.Queue != "" {
		body["queue"] = o.Queue
	}
	if o.Partitions != 0 {
		body["partitions"] = o.Partitions
	}
	var out AppWithSecret
	if err := c.do(ctx, request{method: http.MethodPost, path: "/apps", body: body, key: o.IdempotencyKey, noResend: true, out: &out}); err != nil {
		return nil, err
	}
	if out.SigningSecret == nil && kind == AppKindPush && o.IdempotencyKey == "" {
		// Only a replay answers no secret, and without a key of the caller's, that's ambiguous.
		return &out, &APIError{Status: 0, Code: "outcome_unknown", Message: "the API created the app without returning its signing secret; rotate the secret with RotateSecret"}
	}
	return &out, nil
}

// GetApp reads an app.
func (c *Client) GetApp(ctx context.Context, appID string) (*App, error) {
	var out App
	return &out, c.do(ctx, request{method: http.MethodGet, path: "/apps/" + pe(appID), out: &out})
}

// SyncOptions: an endpoint and a deployment to record, both optional.
type SyncOptions struct {
	Endpoint   string `json:"endpoint,omitempty"`
	Deployment string `json:"deployment,omitempty"`
}

// Sync asks EZGH to call the app's endpoint and record its workflows; run it after each deploy.
// A failed sync is a 409 sync_failed.
func (c *Client) Sync(ctx context.Context, appID string, o SyncOptions) (*App, error) {
	var out App
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/apps/" + pe(appID) + "/sync", body: o, out: &out})
}

// RotateSecret returns a new signing secret; the old ones stay valid for 24 hours. A network
// error isn't resent, as for CreateApp.
func (c *Client) RotateSecret(ctx context.Context, appID string) (*AppWithSecret, error) {
	var out AppWithSecret
	if err := c.do(ctx, request{method: http.MethodPost, path: "/apps/" + pe(appID) + "/rotate-secret", body: map[string]any{}, noResend: true, out: &out}); err != nil {
		return nil, err
	}
	if out.SigningSecret == nil {
		return &out, &APIError{Status: 0, Code: "outcome_unknown", Message: "the API rotated the secret without returning it; rotate it again"}
	}
	return &out, nil
}

// AppsPage is a page of the project's apps.
type AppsPage struct {
	Apps       []App   `json:"apps"`
	NextCursor *string `json:"nextCursor"`
}

// ListApps reads a page of the project's apps.
func (c *Client) ListApps(ctx context.Context, o ListOptions) (*AppsPage, error) {
	var out AppsPage
	if err := c.do(ctx, request{method: http.MethodGet, path: "/apps" + query(o.Cursor, o.Limit), out: &out}); err != nil {
		return nil, err
	}
	return &out, nil
}

// DevAppOptions: User names the developer (default $USER, $USERNAME or $LOGNAME, else the OS
// user); Name is the app's name (default the queue, dev-<user>); Partitions as for CreateApp.
type DevAppOptions struct {
	User       string
	Name       string
	Partitions int
}

// DevApp creates, or finds, a developer's own pull app for dev mode: named (by default) and
// queued DevQueue(user), so a worker with DevMode polls it. workflows-live serves only an app's
// own queue, so each developer needs an app of their own. An app with that name that isn't a
// pull app on that queue is a 409 app_exists.
func (c *Client) DevApp(ctx context.Context, o DevAppOptions) (*App, error) {
	user := o.User
	if user == "" {
		user = devUser()
	}
	queue := DevQueue(user)
	name := o.Name
	if name == "" {
		name = queue
	}
	created, err := c.CreateApp(ctx, name, CreateAppOptions{Kind: AppKindPull, Queue: queue, Partitions: o.Partitions})
	if err == nil {
		return &created.App, nil
	}
	var ae *APIError
	if !errors.As(err, &ae) || !((ae.Status == http.StatusConflict && ae.Code == "app_exists") || ae.Code == "outcome_unknown") {
		return nil, err
	}
	// It exists, or the create's outcome is unknown: find it by name.
	for cursor := ""; ; {
		page, err := c.ListApps(ctx, ListOptions{Cursor: cursor, Limit: 100})
		if err != nil {
			return nil, err
		}
		for i := range page.Apps {
			a := &page.Apps[i]
			if a.Name != name {
				continue
			}
			if a.Kind != AppKindPull || a.Queue == nil || *a.Queue != queue {
				return nil, &APIError{Status: http.StatusConflict, Code: "app_exists", Message: fmt.Sprintf("the app %q exists but isn't a pull app with the queue %s; pass DevAppOptions.Name another name", name, queue)}
			}
			return a, nil
		}
		if page.NextCursor == nil || *page.NextCursor == "" {
			return nil, &APIError{Status: http.StatusNotFound, Code: "not_found", Message: fmt.Sprintf("the dev app %q was neither created nor found", name)}
		}
		cursor = *page.NextCursor
	}
}

// RunStep is one step of a run.
type RunStep struct {
	Seq       int64     `json:"seq"`
	StepID    string    `json:"stepId"`
	Name      string    `json:"name"`
	Kind      string    `json:"kind"`
	Status    string    `json:"status"`
	Attempt   int       `json:"attempt"`
	HasOutput bool      `json:"hasOutput"`
	Error     *RunError `json:"error"`
}

// WorkflowRun is a run of a workflow, as the API answers it. (Run is the step function.)
type WorkflowRun struct {
	// Populated on a Lake dispatch only when the viewer can read that pipeline.
	PipelineID    *string   `json:"pipelineId"`
	PipelineRunID *string   `json:"pipelineRunId"`
	ID            string    `json:"id"`
	RunKey        *string   `json:"runKey"`
	AppID         string    `json:"appId"`
	Workflow      string    `json:"workflow"`
	Status        string    `json:"status"`
	Attempt       int       `json:"attempt"`
	Error         *RunError `json:"error"`
	CauseStepID   *string   `json:"causeStepId"`
	Steps         []RunStep `json:"steps"`
	CreatedAt     string    `json:"createdAt"`
	UpdatedAt     string    `json:"updatedAt"`
	EndedAt       *string   `json:"endedAt"`
	// Labels and Concurrency are nil from an API that predates them, and Concurrency for a run
	// started without one.
	Labels      map[string]string `json:"labels"`
	Concurrency *RunConcurrency   `json:"concurrency"`
}

// RunConcurrency is a run's concurrency key and limit. Waiting: the run has work to do and no
// slot yet (its status is running).
type RunConcurrency struct {
	Key     string `json:"key"`
	Limit   int    `json:"limit"`
	Waiting bool   `json:"waiting"`
}

// Terminal reports whether the run has ended.
func (r *WorkflowRun) Terminal() bool {
	switch r.Status {
	case RunStatusCompleted, RunStatusFailed, RunStatusCancelled, RunStatusTimedOut:
		return true
	}
	return false
}

// StartOptions: RunKey makes the start idempotent (the same key, workflow and input return the
// same run; different input is a 409 run_key_conflict). Labels (at most 10: keys
// ^[A-Za-z0-9_.-]{1,64}$, values 1–256 bytes) find and cancel the run later; anyone who may list
// runs sees them, so never put a secret in one. Child runs inherit Labels and Concurrency.
type StartOptions struct {
	RunKey         string
	IdempotencyKey string
	Labels         map[string]string
	Concurrency    *Concurrency
}

// Concurrency lets at most Limit (1–1,000) of the app's runs with the same Key
// (^[A-Za-z0-9._:-]{1,128}$) work at once; the others wait for a slot. A run gives its slot up
// while it sleeps or waits. The latest start's Limit applies to the key.
type Concurrency struct {
	Key   string `json:"key"`
	Limit int    `json:"limit"`
}

// Start starts a run of workflow with input (JSON; nil for none).
func (c *Client) Start(ctx context.Context, appID, workflow string, input any, o StartOptions) (*WorkflowRun, error) {
	body := map[string]any{"appId": appID, "workflow": workflow}
	if input != nil {
		body["input"] = input
	}
	if o.RunKey != "" {
		body["runKey"] = o.RunKey
	}
	if o.Labels != nil {
		body["labels"] = o.Labels
	}
	if o.Concurrency != nil {
		body["concurrency"] = o.Concurrency
	}
	var out WorkflowRun
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/runs", body: body, key: o.IdempotencyKey, out: &out})
}

// Get reads a run and its steps.
func (c *Client) Get(ctx context.Context, runID string) (*WorkflowRun, error) {
	var out WorkflowRun
	return &out, c.do(ctx, request{method: http.MethodGet, path: "/runs/" + pe(runID), out: &out})
}

// RunSummary is a run in a list. Its Error has only a code and a name.
type RunSummary struct {
	ID            string            `json:"id"`
	RunKey        *string           `json:"runKey"`
	AppID         string            `json:"appId"`
	Workflow      string            `json:"workflow"`
	Status        string            `json:"status"`
	Attempt       int               `json:"attempt"`
	Labels        map[string]string `json:"labels"`
	Error         *RunError         `json:"error"`
	ScheduleID    *string           `json:"scheduleId"`
	ScheduledTime *string           `json:"scheduledTime"`
	ParentRunID   *string           `json:"parentRunId"`
	CreatedAt     string            `json:"createdAt"`
	UpdatedAt     string            `json:"updatedAt"`
	EndedAt       *string           `json:"endedAt"`
}

// RunsPage is a page of the project's runs, newest first.
type RunsPage struct {
	Runs       []RunSummary `json:"runs"`
	NextCursor *string      `json:"nextCursor"`
}

// ListRunsOptions filters and pages runs: a run matches every filter set, with any one of Statuses
// and every one of Labels.
type ListRunsOptions struct {
	Statuses []string
	AppID    string
	Workflow string
	Labels   map[string]string
	Cursor   string
	Limit    int
}

// ListRuns reads a page of the project's runs. The list lags changes by about a second; Get
// doesn't.
func (c *Client) ListRuns(ctx context.Context, o ListRunsOptions) (*RunsPage, error) {
	q := url.Values{}
	for k, v := range map[string]string{"appId": o.AppID, "workflow": o.Workflow} {
		if v != "" {
			q.Set(k, v)
		}
	}
	for _, s := range o.Statuses {
		q.Add("status", s)
	}
	for _, k := range slices.Sorted(maps.Keys(o.Labels)) {
		// The API splits a label at its first ":", so a key with one would match other runs.
		if !protocol.ValidLabelKey(k) {
			return nil, fmt.Errorf("workflows: a label's key matches ^[A-Za-z0-9_.-]{1,64}$; got %q", k)
		}
		q.Add("label", k+":"+o.Labels[k])
	}
	var out RunsPage
	if err := c.do(ctx, request{method: http.MethodGet, path: "/runs" + filteredQuery(q, o.Cursor, o.Limit), out: &out}); err != nil {
		return nil, err
	}
	return &out, nil
}

// CancelOptions: the run's code gets GracePeriodSeconds (0–3600, default 300) to clean up.
type CancelOptions struct {
	GracePeriodSeconds *int
}

// Cancel cancels a run.
func (c *Client) Cancel(ctx context.Context, runID string, o CancelOptions) (*WorkflowRun, error) {
	body := map[string]any{}
	if o.GracePeriodSeconds != nil {
		body["gracePeriodSeconds"] = *o.GracePeriodSeconds
	}
	var out WorkflowRun
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/runs/" + pe(runID) + "/cancel", body: body, out: &out})
}

// CancelAllOptions: the runs with every one of Labels (at least one is required), of the app and
// the workflow when they're set.
type CancelAllOptions struct {
	Labels   map[string]string
	AppID    string
	Workflow string
}

// cancelsAtOnce is how many of CancelAll's cancels are in flight at most.
const cancelsAtOnce = 8

// CancelAll cancels every running run with the labels, and returns how many it cancelled. It lists
// the runs again until it finds none it hasn't cancelled; the list lags about a second, so a run
// started during the call can be missed. At the first error it stops, and returns the error with
// the number cancelled so far.
func (c *Client) CancelAll(ctx context.Context, o CancelAllOptions) (int, error) {
	if len(o.Labels) == 0 {
		return 0, errors.New("workflows: CancelAll needs at least one label")
	}
	seen := map[string]bool{}
	cancelled := 0
	for {
		found := false
		for cursor := ""; ; {
			page, err := c.ListRuns(ctx, ListRunsOptions{Statuses: []string{RunStatusRunning}, AppID: o.AppID, Workflow: o.Workflow, Labels: o.Labels, Cursor: cursor, Limit: 100})
			if err != nil {
				return cancelled, err
			}
			var ids []string
			for _, r := range page.Runs {
				if !seen[r.ID] {
					seen[r.ID], found = true, true
					ids = append(ids, r.ID)
				}
			}
			n, err := c.cancelRuns(ctx, ids)
			cancelled += n
			if err != nil {
				return cancelled, err
			}
			if page.NextCursor == nil || *page.NextCursor == "" {
				break
			}
			cursor = *page.NextCursor
		}
		if !found {
			return cancelled, nil
		}
	}
}

// cancelRuns cancels the runs, cancelsAtOnce at a time, skipping those that have ended. It starts
// no more after an error, and returns how many it cancelled and the first error.
func (c *Client) cancelRuns(ctx context.Context, ids []string) (int, error) {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		n     int
		first error
	)
	slots := make(chan struct{}, cancelsAtOnce)
	for _, id := range ids {
		slots <- struct{}{}
		mu.Lock()
		stop := first != nil
		mu.Unlock()
		if stop {
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			_, err := c.Cancel(ctx, id, CancelOptions{})
			var ae *APIError
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				n++
			case errors.As(err, &ae) && ae.Status == http.StatusConflict && ae.Code == "run_not_running":
			case first == nil:
				first = err
			}
		})
	}
	wg.Wait()
	return n, first
}

// SentRunMessage is a message Send delivered to a run.
type SentRunMessage struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	SentAt string `json:"sentAt"`
}

// Send sends a message to a running run, which reads it with Receive. name matches
// ^[A-Za-z0-9_.-]{1,64}$; body is JSON, at most 32 KiB. The same IdempotencyKey sends one message.
// A run that's cancelling or has ended is a 409 run_not_running; one with 100 unread messages, a
// 409 inbox_full.
func (c *Client) Send(ctx context.Context, runID, name string, body any, o SendOptions) (*SentRunMessage, error) {
	var out SentRunMessage
	if err := c.do(ctx, request{method: http.MethodPost, path: "/runs/" + pe(runID) + "/messages", body: map[string]any{"name": name, "body": body}, key: o.IdempotencyKey, out: &out}); err != nil {
		return nil, err
	}
	return &out, nil
}

// Retry retries a failed run from its failed step; completed steps aren't run again.
func (c *Client) Retry(ctx context.Context, runID string) (*WorkflowRun, error) {
	var out WorkflowRun
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/runs/" + pe(runID) + "/retry", body: map[string]any{}, out: &out})
}

// Output decodes the run's output into into (409 run_not_completed until it completes).
func (c *Client) Output(ctx context.Context, runID string, into any) error {
	return c.do(ctx, request{method: http.MethodGet, path: "/runs/" + pe(runID) + "/payloads/output", out: into})
}

// Input decodes the run's input into into.
func (c *Client) Input(ctx context.Context, runID string, into any) error {
	return c.do(ctx, request{method: http.MethodGet, path: "/runs/" + pe(runID) + "/payloads/input", out: into})
}

// StepOutput decodes a step's output into into.
func (c *Client) StepOutput(ctx context.Context, runID, stepID string, into any) error {
	return c.do(ctx, request{method: http.MethodGet, path: "/runs/" + pe(runID) + "/steps/" + pe(stepID) + "/output", out: into})
}

// RunEvent is one event of a run's history.
type RunEvent struct {
	ID           string          `json:"id"`
	At           string          `json:"at"`
	Type         string          `json:"type"`
	StepID       *string         `json:"stepId"`
	InvocationID *string         `json:"invocationId"`
	Deployment   *string         `json:"deployment"`
	Detail       json.RawMessage `json:"detail"`
}

// EventsPage is a page of a run's events.
type EventsPage struct {
	Events     []RunEvent `json:"events"`
	NextCursor *string    `json:"nextCursor"`
}

// EventsOptions pages events.
type EventsOptions struct {
	Cursor string
	Limit  int
}

func query(cursor string, limit int) string { return filteredQuery(url.Values{}, cursor, limit) }

// filteredQuery is query with a list's filters, q.
func filteredQuery(q url.Values, cursor string, limit int) string {
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if len(q) == 0 {
		return ""
	}
	return "?" + q.Encode()
}

// Events reads a page of the run's events.
func (c *Client) Events(ctx context.Context, runID string, o EventsOptions) (*EventsPage, error) {
	var out EventsPage
	return &out, c.do(ctx, request{method: http.MethodGet, path: "/runs/" + pe(runID) + "/events" + query(o.Cursor, o.Limit), out: &out})
}

// CompleteCallback completes a run's callback step with value (JSON, at most 1 MiB), as the
// caller (workflows.callbacks.complete). The first completion wins: a repeat with the same value
// succeeds, a different one is a 409 callback_completed, and after the timeout it's a 410
// callback_expired.
func (c *Client) CompleteCallback(ctx context.Context, runID, stepID string, value any) (*WorkflowRun, error) {
	var out WorkflowRun
	if err := c.do(ctx, request{method: http.MethodPost, path: "/runs/" + pe(runID) + "/callbacks/" + pe(stepID), body: jsonValue(value), out: &out}); err != nil {
		return nil, err
	}
	return &out, nil
}

// jsonValue makes a nil value JSON null (do sends no body for nil).
func jsonValue(v any) any {
	if v == nil {
		return json.RawMessage("null")
	}
	return v
}

// CompleteCallbackURL completes a callback by its URL (Callback.URL): the token in the URL is
// the only credential, so no API key is sent. Answers as CompleteCallback's: 404 for an unknown
// token, 409 callback_completed, 410 callback_expired or for an ended run.
func CompleteCallbackURL(ctx context.Context, httpc *http.Client, callbackURL string, value any) error {
	httpc = noRedirects(httpc)
	body, err := jsonx.Marshal(jsonValue(value))
	if err != nil {
		return err
	}
	// The URL's token is a credential: errors never include the URL.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		return errors.New("workflows: the callback URL isn't a URL")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := httpc.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return fmt.Errorf("workflows: completing the callback: %w", err)
	}
	data, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	res.Body.Close()
	if res.StatusCode/100 == 2 {
		return nil
	}
	return apiError(res, data)
}

// Schedule overlap policies.
const (
	OverlapSkip      = "skip"
	OverlapAllow     = "allow"
	OverlapBufferOne = "bufferOne"
)

// Schedule is a cron schedule that starts runs of a workflow.
type Schedule struct {
	ID                   string  `json:"id"`
	ResourceName         string  `json:"resourceName"`
	AppID                string  `json:"appId"`
	Workflow             string  `json:"workflow"`
	Name                 string  `json:"name"`
	Cron                 string  `json:"cron"`
	TimeZone             string  `json:"timeZone"`
	Overlap              string  `json:"overlap"`
	JitterSeconds        int     `json:"jitterSeconds"`
	CatchupWindowSeconds int     `json:"catchupWindowSeconds"`
	Paused               bool    `json:"paused"`
	Revision             int64   `json:"revision"`
	NextFireAt           *string `json:"nextFireAt"`
	NextScheduledTime    *string `json:"nextScheduledTime"`
	LastScheduledTime    *string `json:"lastScheduledTime"`
	ActiveRunID          *string `json:"activeRunId"`
	Missed               int64   `json:"missed"`
	Skipped              int64   `json:"skipped"`
	HasInput             bool    `json:"hasInput"`
	CreatedAt            string  `json:"createdAt"`
	UpdatedAt            string  `json:"updatedAt"`
}

// ScheduleSpec creates a schedule. Cron is 5 fields or @hourly, @daily, @weekly, @monthly or
// @yearly, at most once a minute, in TimeZone (an IANA zone, default UTC). Overlap is skip
// (default), allow or bufferOne; JitterSeconds 0–3,600; CatchupWindowSeconds 0–86,400 (default
// 3,600). Input is JSON (at most 1 MiB), nil for none.
type ScheduleSpec struct {
	AppID                string `json:"appId"`
	Workflow             string `json:"workflow"`
	Name                 string `json:"name"`
	Cron                 string `json:"cron"`
	TimeZone             string `json:"timeZone,omitempty"`
	Input                any    `json:"input,omitempty"`
	Overlap              string `json:"overlap,omitempty"`
	JitterSeconds        *int   `json:"jitterSeconds,omitempty"`
	CatchupWindowSeconds *int   `json:"catchupWindowSeconds,omitempty"`
	Paused               bool   `json:"paused,omitempty"`
	// IdempotencyKey makes the create idempotent: a retry with the same key reaches the same
	// schedule.
	IdempotencyKey string `json:"-"`
}

// ScheduleUpdate changes a schedule; nil fields are unchanged.
type ScheduleUpdate struct {
	Workflow             *string `json:"workflow,omitempty"`
	Name                 *string `json:"name,omitempty"`
	Cron                 *string `json:"cron,omitempty"`
	TimeZone             *string `json:"timeZone,omitempty"`
	Input                any     `json:"input,omitempty"`
	Overlap              *string `json:"overlap,omitempty"`
	JitterSeconds        *int    `json:"jitterSeconds,omitempty"`
	CatchupWindowSeconds *int    `json:"catchupWindowSeconds,omitempty"`
}

// ScheduleSummary is a schedule in a list.
type ScheduleSummary struct {
	ID           string `json:"id"`
	ResourceName string `json:"resourceName"`
	AppID        string `json:"appId"`
	Workflow     string `json:"workflow"`
	Name         string `json:"name"`
	Cron         string `json:"cron"`
	TimeZone     string `json:"timeZone"`
	Paused       bool   `json:"paused"`
	Revision     int64  `json:"revision"`
	UpdatedAt    string `json:"updatedAt"`
}

// SchedulesPage is a page of the project's schedules, newest first.
type SchedulesPage struct {
	Schedules  []ScheduleSummary `json:"schedules"`
	NextCursor *string           `json:"nextCursor"`
}

// ListOptions pages a list.
type ListOptions struct {
	Cursor string
	Limit  int
}

// CreateSchedule creates a schedule (workflows.schedules.create, and workflows.runs.start on its
// workflow).
func (c *Client) CreateSchedule(ctx context.Context, s ScheduleSpec) (*Schedule, error) {
	var out Schedule
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/schedules", body: s, key: s.IdempotencyKey, out: &out})
}

// GetSchedule reads a schedule.
func (c *Client) GetSchedule(ctx context.Context, id string) (*Schedule, error) {
	var out Schedule
	return &out, c.do(ctx, request{method: http.MethodGet, path: "/schedules/" + pe(id), out: &out})
}

// ListSchedules reads a page of the project's schedules.
func (c *Client) ListSchedules(ctx context.Context, o ListOptions) (*SchedulesPage, error) {
	var out SchedulesPage
	return &out, c.do(ctx, request{method: http.MethodGet, path: "/schedules" + query(o.Cursor, o.Limit), out: &out})
}

// UpdateSchedule changes a schedule. With revision > 0 it applies only to that revision
// (If-Match): another change in between is a 412 precondition_failed.
func (c *Client) UpdateSchedule(ctx context.Context, id string, revision int64, s ScheduleUpdate) (*Schedule, error) {
	h := http.Header{}
	if revision > 0 {
		h.Set("If-Match", `"`+strconv.FormatInt(revision, 10)+`"`)
	}
	var out Schedule
	return &out, c.do(ctx, request{method: http.MethodPatch, path: "/schedules/" + pe(id), body: s, header: h, out: &out})
}

// PauseSchedule stops a schedule's firings until it's resumed.
func (c *Client) PauseSchedule(ctx context.Context, id string) (*Schedule, error) {
	var out Schedule
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/schedules/" + pe(id) + "/pause", body: map[string]any{}, out: &out})
}

// ResumeSchedule resumes a paused schedule.
func (c *Client) ResumeSchedule(ctx context.Context, id string) (*Schedule, error) {
	var out Schedule
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/schedules/" + pe(id) + "/resume", body: map[string]any{}, out: &out})
}

// TriggerSchedule starts a run of the schedule now. The idempotency key names the run: the same
// key returns the same run (empty: a new random key, resent unchanged on retries).
func (c *Client) TriggerSchedule(ctx context.Context, id string, idempotencyKey string) (*WorkflowRun, error) {
	var out WorkflowRun
	return &out, c.do(ctx, request{method: http.MethodPost, path: "/schedules/" + pe(id) + "/trigger", body: map[string]any{}, key: idempotencyKey, out: &out})
}

// ScheduleInput decodes the schedule's input into into (when it has one: Schedule.HasInput).
func (c *Client) ScheduleInput(ctx context.Context, id string, into any) error {
	return c.do(ctx, request{method: http.MethodGet, path: "/schedules/" + pe(id) + "/payloads/input", out: into})
}

// DeleteSchedule deletes a schedule; its runs continue.
func (c *Client) DeleteSchedule(ctx context.Context, id string) error {
	return c.do(ctx, request{method: http.MethodDelete, path: "/schedules/" + pe(id)})
}
