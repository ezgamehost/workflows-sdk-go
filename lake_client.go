package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultLakeBaseURL = "https://lake.ezghcloud.com"
	lakeArrow          = "application/vnd.apache.arrow.stream"
)

// LakeClientOptions requires an explicit credential for the workload bot.
// A workflow invocation token does not authenticate Lake requests.
type LakeClientOptions struct {
	APIKey     string `json:"-"`
	BaseURL    string
	HTTPClient *http.Client `json:"-"`
}

func (LakeClientOptions) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "workflows.LakeClientOptions{[REDACTED]}")
}
func (LakeClientOptions) LogValue() slog.Value {
	return slog.StringValue("workflows.LakeClientOptions{[REDACTED]}")
}

// LakeClient is scoped to one assignment. It never accepts a service URL
// from the workflow input, a redirect, or a path supplied by the caller.
type LakeClient struct {
	httpc                           *http.Client
	base, key, dispatch, assignment string
	inputs                          []string
	schema                          []LakeColumn
	max                             int64
}

func (LakeClient) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "workflows.LakeClient{[REDACTED]}")
}
func (LakeClient) MarshalJSON() ([]byte, error) { return []byte(`{"redacted":true}`), nil }
func (LakeClient) LogValue() slog.Value         { return slog.StringValue("workflows.LakeClient{[REDACTED]}") }

func NewLakeClient(in LakeInput, opts LakeClientOptions) (*LakeClient, error) {
	if !in.valid() || in.Mode != "transform" || opts.APIKey == "" || strings.IndexFunc(opts.APIKey, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return nil, errLakeInput
	}
	base := opts.BaseURL
	if base == "" {
		base = DefaultLakeBaseURL
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.Path != "" && u.Path != "/" || u.RawPath != "" || strings.ContainsAny(base, "?#\\") {
		return nil, errLakeInput
	}
	local := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return nil, errLakeInput
	}
	a := in.Assignment
	max, _ := lakeCount(a.MaxBytes)
	client := noRedirects(opts.HTTPClient)
	client.Jar = nil
	return &LakeClient{httpc: client, base: u.Scheme + "://" + u.Host + "/v1/organizations/" + in.OrganizationID + "/projects/" + in.ProjectID + "/pipelines/" + in.PipelineID + "/runs/" + in.RunID + "/steps/" + in.NodeID + "/assignments/" + a.AssignmentID,
		key: opts.APIKey, dispatch: in.DispatchID, assignment: a.AssignmentID, inputs: slices.Clone(a.Inputs), schema: slices.Clone(a.Schema), max: max}, nil
}

// LakeAPIError contains only status and retry timing. Status zero means a
// transport failure. The outcome of a write can be recovered via ResumeOutput.
type LakeAPIError struct {
	Status     int
	RetryAfter time.Duration
}

func (e *LakeAPIError) Error() string { return fmt.Sprintf("Lake request failed (HTTP %d)", e.Status) }

type lakeRequest struct {
	method, path     string
	body             []byte
	upload, download *LakePart
	sealKey          string
}

func (c *LakeClient) request(ctx context.Context, op lakeRequest, dst any) ([]byte, error) {
	part, expected, sealKey := op.upload, op.download, op.sealKey
	req, err := http.NewRequestWithContext(ctx, op.method, c.base+op.path, bytes.NewReader(op.body))
	if err != nil {
		return nil, errLakeInput
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Accept", "application/json")
	if expected != nil {
		req.Header.Set("Accept", lakeArrow)
	}
	if part != nil {
		req.Header.Set("Content-Type", lakeArrow)
		req.Header.Set("X-Lake-Digest", part.Digest)
		req.Header.Set("X-Lake-Rows", part.Rows)
	}
	if sealKey != "" {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", sealKey)
	}
	res, err := c.httpc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &LakeAPIError{}
	}
	defer res.Body.Close()
	if res.StatusCode != 200 && !(part != nil && res.StatusCode == 201) {
		e := &LakeAPIError{Status: res.StatusCode}
		if n, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && n > 0 {
			e.RetryAfter = time.Duration(min(n, 86400)) * time.Second
		}
		return nil, e
	}
	typ, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || len(res.Header.Values("Content-Type")) != 1 || len(res.Header.Values("Content-Encoding")) > 1 || res.Uncompressed || res.Header.Get("Content-Encoding") != "" && !strings.EqualFold(res.Header.Get("Content-Encoding"), "identity") {
		return nil, errLakeData
	}
	limit := int64(lakeMaxMetadata)
	if expected != nil {
		limit, _ = lakeCount(expected.Bytes)
		if typ != lakeArrow || res.ContentLength != limit || len(res.Header.Values("X-Lake-Digest")) != 1 || res.Header.Get("X-Lake-Digest") != expected.Digest {
			return nil, errLakeData
		}
	} else if typ != "application/json" || res.ContentLength > limit {
		return nil, errLakeData
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return nil, &LakeAPIError{}
	}
	if expected != nil {
		if int64(len(b)) != limit || lakeSHA(b) != expected.Digest {
			return nil, errLakeData
		}
		return b, nil
	}
	return nil, lakeDecode(b, dst)
}

type lakePage struct {
	Parts []LakePart `json:"parts"`
	Next  *string    `json:"nextCursor"`
}

func (p lakePage) check(start int, seen map[string]bool) error {
	if p.Parts == nil || start+len(p.Parts) > LakeMaxParts {
		return errLakeData
	}
	if p.Next != nil {
		k := *p.Next
		if len(p.Parts) == 0 || start+len(p.Parts) >= LakeMaxParts || k == "" || len(k) > 8192 || seen[lakeSHA([]byte(k))] {
			return errLakeData
		}
		seen[lakeSHA([]byte(k))] = true
	}
	for i, part := range p.Parts {
		if _, _, ok := part.counts(start + i); !ok {
			return errLakeData
		}
	}
	return nil
}

func lakeCursor(c *string) string {
	if c == nil {
		return ""
	}
	return "?cursor=" + url.QueryEscape(*c)
}

// LakeReader retains one page of metadata. Next verifies one complete Arrow
// IPC stream before returning its bytes. Discard the reader on error.
type LakeReader struct {
	client  *LakeClient
	path    string
	schema  []LakeColumn
	page    lakePage
	seen    map[string]bool
	ordinal int
	err     error
}

func (c *LakeClient) OpenInput(ctx context.Context, name string) (*LakeReader, error) {
	if !slices.Contains(c.inputs, name) {
		return nil, errLakeInput
	}
	r := &LakeReader{client: c, path: "/inputs/" + name + "/parts", seen: map[string]bool{}}
	if err := r.load(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *LakeReader) load(ctx context.Context) error {
	var p struct {
		lakePage
		Schema []LakeColumn `json:"schema"`
	}
	_, err := r.client.request(ctx, lakeRequest{method: "GET", path: r.path + lakeCursor(r.page.Next)}, &p)
	if err != nil {
		return err
	}
	if !lakeSchema(p.Schema) || r.schema != nil && !slices.Equal(r.schema, p.Schema) || p.check(r.ordinal, r.seen) != nil {
		return errLakeData
	}
	r.schema, r.page = p.Schema, p.lakePage
	return nil
}

// Schema returns the declared input schema, including for an empty relation.
func (r *LakeReader) Schema() []LakeColumn { return slices.Clone(r.schema) }

// Next returns io.EOF after the last part. No partial bytes escape on failure.
func (r *LakeReader) Next(ctx context.Context) (LakePart, []byte, error) {
	if r.err != nil {
		return LakePart{}, nil, r.err
	}
	if len(r.page.Parts) == 0 && r.page.Next != nil {
		if r.err = r.load(ctx); r.err != nil {
			return LakePart{}, nil, r.err
		}
	}
	if len(r.page.Parts) == 0 {
		return LakePart{}, nil, io.EOF
	}
	p := r.page.Parts[0]
	data, err := r.client.request(ctx, lakeRequest{method: "GET", path: r.path + "/" + strconv.Itoa(p.Ordinal), download: &p}, nil)
	if err != nil {
		r.err = err
		return LakePart{}, nil, err
	}
	r.page.Parts = r.page.Parts[1:]
	r.ordinal++
	return p, data, nil
}

// LakeWriter remembers acknowledgements, never the part bodies. Reproduce
// output in order starting at zero, including after an uncertain request.
type LakeWriter struct {
	client      *LakeClient
	parts       []LakePart
	sealed      *LakeSealed
	next        int
	bytes, rows int64
	err         error
}

func sameSeal(a, b *LakeSealed) bool {
	return a == b || a != nil && b != nil && *a == *b
}

// ResumeOutput compares each previously acknowledged part as it is reproduced.
// It also verifies a prior seal, including a seal whose HTTP response was lost.
func (c *LakeClient) ResumeOutput(ctx context.Context) (*LakeWriter, error) {
	out := &LakeWriter{client: c}
	seen := map[string]bool{}
	var next *string
	var total int64
	for {
		var p struct {
			lakePage
			Sealed *LakeSealed `json:"sealed"`
		}
		_, err := c.request(ctx, lakeRequest{method: "GET", path: "/output" + lakeCursor(next)}, &p)
		if err != nil {
			return nil, err
		}
		if p.check(len(out.parts), seen) != nil || next != nil && !sameSeal(p.Sealed, out.sealed) {
			return nil, errLakeData
		}
		for _, part := range p.Parts {
			n, _ := lakeCount(part.Bytes)
			total += n
			if total > c.max {
				return nil, errLakeData
			}
		}
		out.parts = append(out.parts, p.Parts...)
		out.sealed, next = p.Sealed, p.Next
		if next == nil {
			break
		}
	}
	digest, err := LakeManifestDigest(c.schema, out.parts)
	if err != nil {
		return nil, err
	}
	if out.sealed != nil && (!lakeOpaque.MatchString(out.sealed.ArtifactID) || digest != out.sealed.Digest) {
		return nil, errLakeConflict
	}
	return out, nil
}

// WritePart takes one complete Arrow IPC stream. On error this writer can
// never seal a partial result. Recover by starting again with ResumeOutput.
func (w *LakeWriter) WritePart(ctx context.Context, data []byte, rows int64) (err error) {
	if w.err != nil {
		return w.err
	}
	defer func() { w.err = err }()
	if len(data) == 0 || len(data) > LakeMaxPartBytes || w.next >= LakeMaxParts || rows < 1 || rows > 8*int64(len(data)) || rows > math.MaxInt64-w.rows || w.bytes+int64(len(data)) > w.client.max {
		return errLakeData
	}
	part := LakePart{Ordinal: w.next, Bytes: strconv.Itoa(len(data)), Rows: strconv.FormatInt(rows, 10), Digest: lakeSHA(data)}
	if w.next < len(w.parts) {
		if w.parts[w.next] != part {
			return errLakeConflict
		}
	} else {
		if w.sealed != nil {
			return errLakeConflict
		}
		var ack LakePart
		_, err = w.client.request(ctx, lakeRequest{method: "PUT", path: "/output/parts/" + strconv.Itoa(w.next), body: data, upload: &part}, &ack)
		if err != nil {
			return err
		}
		if ack != part {
			return errLakeConflict
		}
		w.parts = append(w.parts, ack)
	}
	w.next++
	w.bytes += int64(len(data))
	w.rows += rows
	return nil
}

// Seal binds the complete output schema, row count and ordered part manifest.
// Calling it without WritePart explicitly seals zero rows with that schema.
func (w *LakeWriter) Seal(ctx context.Context) (LakeSealed, error) {
	if w.err != nil {
		return LakeSealed{}, w.err
	}
	if w.next != len(w.parts) {
		return LakeSealed{}, errLakeConflict
	}
	if w.sealed != nil {
		return *w.sealed, nil
	}
	c := w.client
	digest, err := LakeManifestDigest(c.schema, w.parts)
	if err != nil {
		return LakeSealed{}, err
	}
	key := "lake-seal-" + lakeSHA([]byte(c.dispatch+"\n"+c.assignment+"\n"+digest))
	b, err := json.Marshal(map[string]any{"partCount": w.next, "rows": strconv.FormatInt(w.rows, 10), "schema": c.schema, "manifestDigest": digest})
	if err != nil {
		return LakeSealed{}, errLakeData
	}
	var receipt LakeSealed
	_, err = c.request(ctx, lakeRequest{method: "POST", path: "/output/seal", body: b, sealKey: key}, &receipt)
	if err != nil {
		w.err = err
		return LakeSealed{}, err
	}
	if !lakeOpaque.MatchString(receipt.ArtifactID) || receipt.Digest != digest {
		w.err = errLakeConflict
		return LakeSealed{}, w.err
	}
	w.sealed = &receipt
	return receipt, nil
}

// TransformLake journals just a sealed receipt, never a part, credentials or
// an application error. fn runs in one ordinary retryable step and must emit
// the same ordered parts on retry. It should propagate all read/write errors.
func TransformLake(ctx Context, name string, in LakeInput, o LakeClientOptions, fn func(StepContext, *LakeClient, *LakeWriter) error, opts ...StepOption) (LakeSealed, error) {
	return Run(ctx, name, func(sc StepContext) (receipt LakeSealed, err error) {
		defer func() {
			if recover() != nil {
				err = errors.New("workflows: Lake transform failed")
			}
			if err != nil {
				receipt = LakeSealed{}
				err = lakeStepError(err)
			}
		}()
		if !in.MatchesRun(ctx.Run().ID) {
			return LakeSealed{}, errLakeInput
		}
		c, err := NewLakeClient(in, o)
		if err != nil {
			return LakeSealed{}, err
		}
		out, err := c.ResumeOutput(sc)
		if err != nil {
			return LakeSealed{}, err
		}
		if err = fn(sc, c, out); err != nil {
			return LakeSealed{}, err
		}
		return out.Seal(sc)
	}, opts...)
}

func lakeStepError(err error) error {
	safe := errors.New("workflows: Lake transform failed")
	var e *LakeAPIError
	if errors.As(err, &e) && e != nil {
		if e.Status >= 300 && e.Status < 500 && e.Status != 408 && e.Status != 429 && !(e.Status == 409 && e.RetryAfter > 0) {
			return NonRetriable(safe)
		}
		if e.RetryAfter > 0 {
			return RetryAfter(safe, min(e.RetryAfter, 24*time.Hour))
		}
	}
	if errors.Is(err, errLakeInput) || errors.Is(err, errLakeConflict) || errors.Is(err, errLakeData) || errors.Is(err, ErrNonRetriable) {
		return NonRetriable(safe)
	}
	return safe
}
