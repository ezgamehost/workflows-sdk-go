package workflows

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const lakeTestKey = "test-workload-bot-credential"
const lakePath = "/v1/organizations/0199a3c2-5b1e-7d40-9f3a-2c8e6b1d4f70/projects/0199a3c2-5b1e-7d40-9f3a-2c8e6b1d4f71/pipelines/lpl_7t478fy5s012/runs/lpr_987654321xyz/steps/transform/assignments/assign_1"

// The application projection of the service-template lake-workflow examples and vectors.
type lakeFixture struct {
	Gate, Transform, AfterPublish LakeInput
	Manifests                     []struct {
		Schema                  []LakeColumn
		Parts                   []LakePart
		ManifestDigest, SealKey string
	}
}

func lakeExample(t *testing.T) lakeFixture {
	t.Helper()
	b, err := os.ReadFile("testdata/lake.json")
	if err != nil {
		t.Fatal(err)
	}
	var v lakeFixture
	if err = json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestLakeInputsAndReceipts(t *testing.T) {
	v := lakeExample(t)
	if !v.Gate.MatchesRun("92c10767-130c-83bf-a869-56b7f5af3f65") || !v.AfterPublish.MatchesRun("8fa17755-8ecb-815f-9424-db226ca89fd1") || v.Gate.MatchesRun("cc18dd82-7a9a-8102-825b-e2d8c2b8b1eb") {
		t.Fatal("incorrect workflow run binding")
	}
	for _, decision := range []string{"approve", "reject"} {
		a, err := v.Gate.Decide(decision)
		if err != nil || a.Decision != decision || a.ReviewID != v.Gate.Review.ReviewID || a.Digest != v.Gate.Review.Digest {
			t.Fatalf("gate %v %v", a, err)
		}
	}
	if _, err := v.Gate.Decide("approved"); err == nil {
		t.Fatal("accepted an unknown decision")
	}
	if _, err := v.Transform.Decide("approve"); err == nil {
		t.Fatal("accepted a transform decision")
	}
	ack, err := v.AfterPublish.Acknowledge()
	if err != nil || show(ack) != `{"deliveryId":"`+v.AfterPublish.Delivery.DeliveryID+`"}` {
		t.Fatal("wrong delivery")
	}
	if _, err = v.Gate.Acknowledge(); err == nil {
		t.Fatal("accepted a gate as a delivery")
	}
	for _, m := range v.Manifests {
		d, err := LakeManifestDigest(m.Schema, m.Parts)
		if err != nil || d != m.ManifestDigest {
			t.Fatalf("manifest %s %v", d, err)
		}
	}
	b := show(v.Transform)
	for _, bad := range []string{
		strings.Replace(b, `"nodeId":"transform"`, `"nodeId":"../records"`, 1),
		strings.Replace(b, `"assignmentId":"assign_1"`, `"assignmentId":"a?b"`, 1),
		strings.Replace(b, `"required":false,`, "", 1),
		strings.Replace(b, `"fieldId":2`, `"fieldId":1`, 1),
		strings.Replace(b, `"clean"`, `"clean","clean"`, 1),
		strings.Replace(b, `"epoch":2`, `"epoch":0`, 1),
		strings.Replace(b, `"epoch":2`, `"epoch":2,"url":"https://elsewhere"`, 1),
		strings.Replace(b, `"maxBytes":"1073741824"`, `"maxBytes":"-1"`, 1),
		strings.Replace(b, `decimal(38,2)`, `decimal(1,2)`, 1),
	} {
		var in LakeInput
		if json.Unmarshal([]byte(bad), &in) == nil {
			t.Fatalf("bad input accepted %s", bad)
		}
	}
}

func lakeServer(t *testing.T, f func(http.ResponseWriter, *http.Request, string)) LakeClientOptions {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, lakePath+"/") || r.Header.Get("Authorization") != "Bearer "+lakeTestKey || r.Header.Get("Cookie") != "" {
			t.Error("wrong scope or authentication")
		}
		w.Header().Set("Content-Type", "application/json")
		f(w, r, r.Method+" "+strings.TrimPrefix(r.URL.Path, lakePath))
	}))
	t.Cleanup(s.Close)
	return LakeClientOptions{APIKey: lakeTestKey, BaseURL: s.URL}
}

func TestLakeStepStreamsResumesAndReplaysOnlyTheReceipt(t *testing.T) {
	v := lakeExample(t)
	m := v.Manifests[1]
	var requests, puts, seals atomic.Int32
	receipt := LakeSealed{ArtifactID: "artifact_1", Digest: m.ManifestDigest}
	o := lakeServer(t, func(w http.ResponseWriter, r *http.Request, op string) {
		requests.Add(1)
		switch op {
		case "GET /inputs/clean/parts":
			if r.URL.Query().Get("cursor") == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{"schema": m.Schema, "parts": m.Parts[:1], "nextCursor": "signed +/="})
			} else if r.URL.Query().Get("cursor") == "signed +/=" {
				_ = json.NewEncoder(w).Encode(map[string]any{"schema": m.Schema, "parts": m.Parts[1:], "nextCursor": nil})
			} else {
				t.Error("incorrect cursor")
			}
		case "GET /inputs/clean/parts/0", "GET /inputs/clean/parts/1":
			i, _ := strconv.Atoi(op[len(op)-1:])
			w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
			w.Header().Set("Content-Length", m.Parts[i].Bytes)
			w.Header().Set("X-Lake-Digest", m.Parts[i].Digest)
			io.WriteString(w, []string{"abc", "defg"}[i])
		case "GET /output":
			if seals.Load() > 0 {
				_ = json.NewEncoder(w).Encode(map[string]any{"parts": m.Parts, "nextCursor": nil, "sealed": receipt})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{"parts": m.Parts[:1], "nextCursor": nil, "sealed": nil})
			}
		case "PUT /output/parts/1":
			puts.Add(1)
			b, _ := io.ReadAll(r.Body)
			if string(b) != "defg" || r.Header.Get("Content-Type") != "application/vnd.apache.arrow.stream" || r.Header.Get("X-Lake-Digest") != m.Parts[1].Digest || r.Header.Get("X-Lake-Rows") != "2" || r.ContentLength != 4 {
				t.Error("bad upload")
			}
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(m.Parts[1])
		case "POST /output/seal":
			seals.Add(1)
			var b struct {
				Schema               []LakeColumn
				Rows, ManifestDigest string
				PartCount            int
			}
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil || !slices.Equal(b.Schema, m.Schema) || b.PartCount != 2 || b.Rows != "3" || b.ManifestDigest != m.ManifestDigest || r.Header.Get("Idempotency-Key") != m.SealKey {
				t.Error("bad seal")
			}
			_ = json.NewEncoder(w).Encode(receipt)
		default:
			t.Errorf("unexpected %s", op)
			w.WriteHeader(404)
		}
	})
	wf := New("transform", func(ctx Context, in LakeInput) (LakeSealed, error) {
		return TransformLake(ctx, "transform", in, o, func(sc StepContext, c *LakeClient, out *LakeWriter) error {
			in, err := c.OpenInput(sc, "clean")
			if err != nil {
				return err
			}
			if !slices.Equal(in.Schema(), m.Schema) {
				return errors.New("schema changed")
			}
			for {
				p, data, err := in.Next(sc)
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				rows, _ := strconv.ParseInt(p.Rows, 10, 64)
				if err = out.WritePart(sc, data, rows); err != nil {
					return err
				}
			}
		})
	})
	for range 2 {
		inv := invocation("transform", v.Transform)
		inv.Run.ID = "cc18dd82-7a9a-8102-825b-e2d8c2b8b1eb"
		cmds := run(t, wf, inv, &fakeIO{})
		if len(cmds) != 2 || cmds[0].Type != "stepCompleted" || string(cmds[0].Output) != show(receipt) || string(cmds[1].Output) != show(receipt) {
			t.Fatalf("unexpected history %s", show(cmds))
		}
	}
	before := requests.Load()
	ordinary := run(t, wf, invocation("transform", v.Transform), &fakeIO{})
	if len(ordinary) == 0 || ordinary[0].Type != "stepFailed" || requests.Load() != before {
		t.Fatal("ordinary workflow run borrowed a workload credential")
	}
	if puts.Load() != 1 || seals.Load() != 1 {
		t.Fatalf("rewrote output %d %d", puts.Load(), seals.Load())
	}
	count := requests.Load()
	prior := invocation("transform", v.Transform, entry(1, "transform", "run", "completed", 1, show(receipt)))
	prior.Run.ID = "cc18dd82-7a9a-8102-825b-e2d8c2b8b1eb"
	replay := run(t, wf, prior, &fakeIO{})
	if len(replay) != 1 || string(replay[0].Output) != show(receipt) || count != requests.Load() {
		t.Fatal("replay repeated I/O")
	}
}

func TestLakeEmptyAndConflictingOutputs(t *testing.T) {
	v := lakeExample(t)
	m := v.Manifests[0]
	for _, state := range []string{"empty", "mismatch", "short", "budget", "badSeal", "badAck", "oversized", "overlong", "nonContiguous"} {
		t.Run(state, func(t *testing.T) {
			o := lakeServer(t, func(w http.ResponseWriter, r *http.Request, op string) {
				switch op {
				case "GET /output":
					parts := []LakePart{}
					if state == "short" || state == "mismatch" {
						parts = v.Manifests[1].Parts
					}
					if state == "nonContiguous" {
						parts = v.Manifests[1].Parts[1:]
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"parts": parts, "nextCursor": nil, "sealed": nil})
				case "POST /output/seal":
					if state != "empty" && state != "badSeal" {
						t.Error("unexpected seal")
					}
					var b struct {
						PartCount            int
						Rows, ManifestDigest string
						Schema               []LakeColumn
					}
					if json.NewDecoder(r.Body).Decode(&b) != nil || b.PartCount != 0 || b.Rows != "0" || b.ManifestDigest != m.ManifestDigest || r.Header.Get("Idempotency-Key") != m.SealKey || !slices.Equal(b.Schema, m.Schema) {
						t.Error("wrong empty seal")
					}
					d := m.ManifestDigest
					if state == "badSeal" {
						d = strings.Repeat("a", 64)
					}
					_ = json.NewEncoder(w).Encode(LakeSealed{ArtifactID: "art", Digest: d})
				case "PUT /output/parts/0":
					if state != "badAck" {
						t.Error("unexpected upload")
					}
					_ = json.NewEncoder(w).Encode(v.Manifests[1].Parts[1])
				default:
					t.Errorf("unexpected request %s", op)
				}
			})
			in := lakeExample(t).Transform
			if state == "budget" {
				in.Assignment.MaxBytes = "2"
			}
			c, err := NewLakeClient(in, o)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.ResumeOutput(t.Context())
			if err == nil {
				switch state {
				case "mismatch", "budget", "badAck":
					err = out.WritePart(t.Context(), []byte("xyz"), 1)
				case "oversized":
					err = out.WritePart(t.Context(), make([]byte, 8<<20+1), 1)
				case "overlong":
					err = out.WritePart(t.Context(), nil, 1)
				default:
					_, err = out.Seal(t.Context())
				}
			}
			if (err == nil) != (state == "empty") {
				t.Fatalf("unexpected error %v", err)
			}
		})
	}
}

func TestLakeScopeHeadersIntegrityAndSafeFailures(t *testing.T) {
	v := lakeExample(t)
	m := v.Manifests[1]
	for _, base := range []string{"http://example.com", "https://example.com/other", "https://user@host", "https://evil/?path=1", "https://example.com/#bad", "file:///tmp"} {
		if _, err := NewLakeClient(v.Transform, LakeClientOptions{APIKey: lakeTestKey, BaseURL: base}); err == nil {
			t.Fatal("bad origin")
		}
	}
	if _, err := NewLakeClient(v.Transform, LakeClientOptions{}); err == nil {
		t.Fatal("implicit credentials")
	}
	for _, state := range []string{"data", "header", "length", "redirect", "retry", "wrongType", "noLength", "timed", "duplicate", "overflow"} {
		t.Run(state, func(t *testing.T) {
			o := lakeServer(t, func(w http.ResponseWriter, r *http.Request, op string) {
				if op == "GET /inputs/clean/parts" {
					switch state {
					case "retry":
						w.Header().Set("Retry-After", "45")
						w.WriteHeader(429)
						io.WriteString(w, lakeTestKey)
						return
					case "redirect":
						http.Redirect(w, r, lakePath+"/forbidden", http.StatusTemporaryRedirect)
						return
					case "timed":
						w.WriteHeader(410)
						return
					case "duplicate":
						io.WriteString(w, `{"schema":null,"parts":[],"nextCursor":null,"schema":`+show(m.Schema)+`}`)
						return
					}
					parts := slices.Clone(m.Parts[:1])
					if state == "overflow" {
						parts[0].Rows = "9223372036854775808"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"schema": m.Schema, "parts": parts, "nextCursor": nil})
					return
				}
				if op != "GET /inputs/clean/parts/0" {
					t.Error("unknown scope or redirected request")
				}
				w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
				w.Header().Set("X-Lake-Digest", m.Parts[0].Digest)
				if state == "header" {
					w.Header().Set("X-Lake-Digest", m.Parts[1].Digest)
				}
				if state == "wrongType" {
					w.Header().Set("Content-Type", "application/json")
				}
				if state == "noLength" {
					w.(http.Flusher).Flush()
				}
				b := []byte("abc")
				if state == "data" {
					b = []byte("bad")
				}
				if state == "length" {
					b = append(b, 'd')
				}
				_, _ = w.Write(b)
			})
			c, err := NewLakeClient(v.Transform, o)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal(c)
			if bytes.Contains(b, []byte(lakeTestKey)) || strings.Contains(fmt.Sprintf("%#v %+v", c, *c), lakeTestKey) {
				t.Fatal("leaked credentials")
			}
			if _, err = c.OpenInput(t.Context(), "other"); err == nil {
				t.Fatal("unassigned input")
			}
			input, err := c.OpenInput(t.Context(), "clean")
			if err == nil {
				_, data, e := input.Next(t.Context())
				if len(data) != 0 || e == io.EOF {
					t.Fatal("unverified input was released")
				}
				err = e
			}
			if err == nil || strings.Contains(err.Error(), lakeTestKey) {
				t.Fatal("unsafe response")
			}
			var e *LakeAPIError
			if state == "retry" && (!errors.As(err, &e) || e.Status != 429 || e.RetryAfter != 45*time.Second) {
				t.Fatal("retry hint lost")
			}
		})
	}
}

func TestLakeTransformSanitizesApplicationFailures(t *testing.T) {
	v := lakeExample(t)
	o := lakeServer(t, func(w http.ResponseWriter, r *http.Request, op string) {
		io.WriteString(w, `{"parts":[],"sealed":null,"nextCursor":null}`)
	})
	for _, p := range []bool{false, true} {
		wf := New("transform", func(ctx Context, in LakeInput) (LakeSealed, error) {
			return TransformLake(ctx, "transform", in, o, func(StepContext, *LakeClient, *LakeWriter) error {
				if p {
					panic(lakeTestKey)
				}
				return errors.New(lakeTestKey)
			})
		})
		inv := invocation("transform", v.Transform)
		inv.Run.ID = "cc18dd82-7a9a-8102-825b-e2d8c2b8b1eb"
		cmds := run(t, wf, inv, &fakeIO{})
		if len(cmds) == 0 || cmds[0].Type != "stepFailed" || strings.Contains(show(cmds), lakeTestKey) {
			t.Fatal("unsafe step failure")
		}
	}
}

func TestLakeRunLinksAreOptional(t *testing.T) {
	for _, raw := range []string{`{}`, `{"pipelineId":null,"pipelineRunId":null}`, `{"pipelineId":"lpl_7t478fy5s012","pipelineRunId":"lpr_987654321xyz"}`} {
		var run WorkflowRun
		if json.Unmarshal([]byte(raw), &run) != nil {
			t.Fatal("invalid links")
		}
		if strings.Contains(raw, "lpr_") {
			if run.PipelineID == nil || *run.PipelineID != "lpl_7t478fy5s012" || run.PipelineRunID == nil || *run.PipelineRunID != "lpr_987654321xyz" {
				t.Fatal("missing pipeline links")
			}
		} else if run.PipelineID != nil || run.PipelineRunID != nil {
			t.Fatal("unexpected pipeline links")
		}
	}
}

func TestLakeUnknownPartOutcomeAndPaginationFences(t *testing.T) {
	v := lakeExample(t)
	m := v.Manifests[1]
	for _, state := range []string{"lost", "denied", "badNext", "differentSchema", "cycle", "differentSeal", "changedOrdinal", "failedSeal", "overflow"} {
		t.Run(state, func(t *testing.T) {
			var puts, seals atomic.Int32
			o := lakeServer(t, func(w http.ResponseWriter, r *http.Request, op string) {
				cursor := r.URL.Query().Get("cursor")
				switch op {
				case "GET /output":
					if state == "denied" {
						w.WriteHeader(403)
						io.WriteString(w, lakeTestKey)
						return
					}
					var receipt any
					if state == "differentSeal" && cursor != "" {
						receipt = LakeSealed{"a", m.ManifestDigest}
					}
					parts := m.Parts[:1]
					var next any = "next"
					if cursor != "" {
						next = nil
						parts = m.Parts[1:]
					}
					if state == "badNext" {
						parts = []LakePart{}
					}
					if state == "cycle" && cursor != "" {
						next = "next"
					}
					if state == "changedOrdinal" && cursor != "" {
						parts = m.Parts[:1]
					}
					if state == "lost" && puts.Load() == 0 {
						next = nil
					}
					if state == "overflow" && cursor != "" {
						parts = slices.Clone(parts)
						parts[0].Rows = "9223372036854775807"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"parts": parts, "nextCursor": next, "sealed": receipt})
				case "PUT /output/parts/1":
					puts.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{"interrupted": true})
				case "GET /inputs/clean/parts":
					s := slices.Clone(m.Schema)
					parts := m.Parts[:1]
					var next any = "next"
					if cursor != "" {
						s[1].Type = "string"
						parts = m.Parts[1:]
						next = nil
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"parts": parts, "nextCursor": next, "schema": s})
				case "GET /inputs/clean/parts/0":
					w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
					w.Header().Set("X-Lake-Digest", m.Parts[0].Digest)
					io.WriteString(w, "abc")
				case "POST /output/seal":
					seals.Add(1)
					if state == "failedSeal" {
						w.Header().Set("Retry-After", "30")
						w.WriteHeader(503)
						return
					}
					_ = json.NewEncoder(w).Encode(LakeSealed{"art", m.ManifestDigest})
				default:
					t.Error("unvalidated extra request")
				}
			})
			c, err := NewLakeClient(v.Transform, o)
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			if state == "differentSchema" {
				in, err := c.OpenInput(ctx, "clean")
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err = in.Next(ctx); err != nil {
					t.Fatal(err)
				}
				if _, b, e := in.Next(ctx); e == nil || b != nil {
					t.Fatal("changed schema")
				}
				return
			}
			out, err := c.ResumeOutput(ctx)
			if state != "lost" && state != "failedSeal" {
				if err == nil || strings.Contains(err.Error(), lakeTestKey) {
					t.Fatal("invalid page accepted")
				}
				if state == "denied" && !errors.Is(lakeStepError(err), ErrNonRetriable) {
					t.Fatal("permission denied should be terminal")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = out.WritePart(ctx, []byte("abc"), 1); err != nil {
				t.Fatal(err)
			}
			err = out.WritePart(ctx, []byte("defg"), 2)
			if state == "failedSeal" {
				if err != nil {
					t.Fatal(err)
				}
				_, err = out.Seal(ctx)
				var retry *retryAfter
				if !errors.As(lakeStepError(err), &retry) {
					t.Fatal("missing Retry-After")
				}
				return
			}
			if err == nil {
				t.Fatal("unconfirmed write")
			}
			if _, err = out.Seal(ctx); err == nil || seals.Load() != 0 {
				t.Fatal("failed writer sealed a partial result")
			}
			out, err = c.ResumeOutput(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err = out.WritePart(ctx, []byte("abc"), 1); err != nil {
				t.Fatal(err)
			}
			if err = out.WritePart(ctx, []byte("defg"), 2); err != nil {
				t.Fatal(err)
			}
			s, err := out.Seal(ctx)
			if err != nil || s.Digest != m.ManifestDigest || seals.Load() != 1 || puts.Load() != 1 {
				t.Fatal("lost write was sent again")
			}
		})
	}
}

func TestLakeEmptyOutputsUseNoParts(t *testing.T) {
	m := lakeExample(t).Manifests[1]
	for _, n := range []string{"0", "25"} {
		p := m.Parts[0]
		p.Rows = n
		if _, err := LakeManifestDigest(m.Schema, []LakePart{p}); err == nil {
			t.Fatalf("accepted %s rows in 3 bytes", n)
		}
	}
}
