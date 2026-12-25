package workflows

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const projectPath = "/v1/organizations/org/projects/proj"

func TestStartSendsLabelsAndConcurrency(t *testing.T) {
	c, reqs := apiServer(t, func(n int, _ *http.Request, w http.ResponseWriter) {
		if n == 1 {
			_, _ = w.Write([]byte(`{"id":"r1","labels":{"tenant":"acme"},"concurrency":{"key":"acme","limit":3,"waiting":true}}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"r2"}`)) // an older API omits both
	})
	ctx := context.Background()
	r, err := c.Start(ctx, "app", "wf", nil, StartOptions{Labels: map[string]string{"tenant": "acme"}, Concurrency: &Concurrency{Key: "acme", Limit: 3}})
	if err != nil || r.Labels["tenant"] != "acme" || r.Concurrency == nil || *r.Concurrency != (RunConcurrency{Key: "acme", Limit: 3, Waiting: true}) {
		t.Fatalf("%+v %v", r, err)
	}
	if got := (*reqs)[0].body; got != `{"appId":"app","concurrency":{"key":"acme","limit":3},"labels":{"tenant":"acme"},"workflow":"wf"}` {
		t.Fatalf("body %s", got)
	}
	r, err = c.Start(ctx, "app", "wf", nil, StartOptions{})
	if err != nil || r.Labels != nil || r.Concurrency != nil || (*reqs)[1].body != `{"appId":"app","workflow":"wf"}` {
		t.Fatalf("%+v %v %s", r, err, (*reqs)[1].body)
	}
}

func TestListRuns(t *testing.T) {
	c, reqs := apiServer(t, func(_ int, _ *http.Request, w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"runs":[{"id":"r1","status":"failed","labels":{"tenant":"acme"},"error":{"code":"user","name":"Error"}}],"nextCursor":"c2"}`))
	})
	p, err := c.ListRuns(context.Background(), ListRunsOptions{Statuses: []string{RunStatusFailed, RunStatusTimedOut}, AppID: "a1", Workflow: "wf", Labels: map[string]string{"tenant": "acme:eu", "env": "prod"}, Cursor: "c1", Limit: 10})
	if err != nil || len(p.Runs) != 1 || p.Runs[0].Labels["tenant"] != "acme" || p.Runs[0].Error.Name != "Error" || p.NextCursor == nil || *p.NextCursor != "c2" {
		t.Fatalf("%+v %v", p, err)
	}
	if got := (*reqs)[0].path; got != projectPath+"/runs?appId=a1&cursor=c1&label=env%3Aprod&label=tenant%3Aacme%3Aeu&limit=10&status=failed&status=timedOut&workflow=wf" {
		t.Fatal(got)
	}
	if _, err := c.ListRuns(context.Background(), ListRunsOptions{}); err != nil || (*reqs)[1].path != projectPath+"/runs" {
		t.Fatalf("%v %s", err, (*reqs)[1].path)
	}
}

// "a:b" would be sent as a:b:c, which the API reads as the label a with the value b:c.
func TestLabelKeysAreCheckedBeforeListing(t *testing.T) {
	c, reqs := apiServer(t, func(_ int, _ *http.Request, w http.ResponseWriter) { _, _ = w.Write([]byte(`{"runs":[]}`)) })
	for _, k := range []string{"a:b", "", "has space", strings.Repeat("k", 65)} {
		labels := map[string]string{"ok": "v", k: "c"}
		_, lerr := c.ListRuns(context.Background(), ListRunsOptions{Labels: labels})
		_, cerr := c.CancelAll(context.Background(), CancelAllOptions{Labels: labels})
		if lerr == nil || cerr == nil || len(*reqs) != 0 {
			t.Errorf("%q: %v, %v after %d requests", k, lerr, cerr, len(*reqs))
		}
	}
}

// Two pages, the second repeating a run, one run that has just ended, and a run started meanwhile.
func TestCancelAllUntilAPassFindsNoneNew(t *testing.T) {
	var lists atomic.Int32
	c, reqs := apiServer(t, func(_ int, r *http.Request, w http.ResponseWriter) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/r2/cancel"):
			w.WriteHeader(409)
			_, _ = w.Write([]byte(`{"error":{"code":"run_not_running","message":"The run has already ended"}}`))
		case r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`{"status":"cancelling"}`))
		default:
			_, _ = w.Write([]byte([]string{
				`{"runs":[{"id":"r1"},{"id":"r2"}],"nextCursor":"p2"}`,
				`{"runs":[{"id":"r2"},{"id":"r3"}],"nextCursor":null}`,
				`{"runs":[{"id":"r4"},{"id":"r1"}],"nextCursor":null}`, // the list lags: r1 is still in it
				`{"runs":[{"id":"r1"}],"nextCursor":null}`,
			}[lists.Add(1)-1]))
		}
	})
	n, err := c.CancelAll(context.Background(), CancelAllOptions{Labels: map[string]string{"tenant": "acme"}, AppID: "a1", Workflow: "wf"})
	if err != nil || n != 3 || lists.Load() != 4 {
		t.Fatalf("%d %v after %d lists", n, err, lists.Load())
	}
	cancels := map[string]int{}
	for _, r := range *reqs {
		if r.method == http.MethodPost {
			cancels[strings.TrimPrefix(r.path, projectPath+"/runs/")]++
		} else if !strings.Contains(r.path, "appId=a1&") || !strings.Contains(r.path, "label=tenant%3Aacme&limit=100&status=running&workflow=wf") {
			t.Errorf("list %s", r.path)
		}
	}
	if fmt.Sprint(cancels) != "map[r1/cancel:1 r2/cancel:1 r3/cancel:1 r4/cancel:1]" {
		t.Fatalf("cancels %v", cancels)
	}
}

func TestCancelAllRunsEightAtATimeAndStopsAtAnError(t *testing.T) {
	var list []string
	for i := range 40 {
		list = append(list, fmt.Sprintf(`{"id":"r%d"}`, i))
	}
	var running, most, cancels atomic.Int32
	c, _ := apiServer(t, func(_ int, r *http.Request, w http.ResponseWriter) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"runs":[` + strings.Join(list, ",") + `],"nextCursor":null}`))
			return
		}
		now := running.Add(1)
		defer running.Add(-1)
		for m := most.Load(); now > m && !most.CompareAndSwap(m, now); m = most.Load() {
		}
		time.Sleep(10 * time.Millisecond)
		if cancels.Add(1) == 20 {
			w.WriteHeader(403)
			_, _ = w.Write([]byte(`{"error":{"code":"access_denied","message":"no"}}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	})
	n, err := c.CancelAll(context.Background(), CancelAllOptions{Labels: map[string]string{"a": "b"}})
	var ae *APIError
	if !errors.As(err, &ae) || ae.Code != "access_denied" || n != int(cancels.Load())-1 || n >= 39 || most.Load() > 8 || most.Load() < 2 {
		t.Fatalf("%d %v: %d cancels, at most %d at once", n, err, cancels.Load(), most.Load())
	}
}

func TestCancelAllNeedsALabelAndHonoursItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c, reqs := apiServer(t, func(_ int, r *http.Request, w http.ResponseWriter) {
		if r.Method == http.MethodPost {
			cancel()
			<-r.Context().Done()
			return
		}
		_, _ = w.Write([]byte(`{"runs":[{"id":"r1"}],"nextCursor":"more"}`))
	})
	if _, err := c.CancelAll(ctx, CancelAllOptions{AppID: "a1"}); err == nil || len(*reqs) != 0 {
		t.Fatalf("%v after %d requests", err, len(*reqs))
	}
	if n, err := c.CancelAll(ctx, CancelAllOptions{Labels: map[string]string{"a": "b"}}); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("%d %v", n, err)
	}
}
