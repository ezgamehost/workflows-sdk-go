package workflows

import (
	"testing"
	"time"

	"github.com/ezgamehost/workflows-sdk-go/internal/protocol"
)

func patchedEntry(seq int64, id, answer string) protocol.JournalEntry {
	e := entry(seq, "patched:"+id, "value", "completed", 1, answer)
	e.StepID = "patched:" + id
	return e
}

func patchedWF() Workflow {
	return New("patched", func(ctx Context, _ none) (string, error) {
		if Patched(ctx, "v2") {
			return step(ctx, "new", "new")
		}
		return step(ctx, "old", "old")
	})
}

func TestPatchedDecidesOnceAtTheFrontier(t *testing.T) {
	retrying := entry(1, "old", "run", "retrying", 1, "")
	retrying.Error = &protocol.WireError{Code: "user", Name: "Error", Message: "boom"}
	for name, tc := range map[string]struct {
		journal  []protocol.JournalEntry
		recorded string // the valueRecorded's value; "" for none
		output   string
	}{
		"new run":          {nil, "true", `"new"`},
		"old in flight":    {[]protocol.JournalEntry{retrying}, "false", `"old"`},
		"old completed":    {[]protocol.JournalEntry{entry(1, "old", "run", "completed", 1, `"old"`)}, "false", `"old"`},
		"recorded true":    {[]protocol.JournalEntry{patchedEntry(1, "v2", "true")}, "", `"new"`},
		"recorded false":   {[]protocol.JournalEntry{entry(1, "old", "run", "completed", 1, `"old"`), patchedEntry(2, "v2", "false")}, "", `"old"`},
		"another retired":  {[]protocol.JournalEntry{patchedEntry(1, "v1", "true")}, "true", `"new"`},
		"retired, old ran": {[]protocol.JournalEntry{patchedEntry(1, "v1", "true"), entry(2, "old", "run", "completed", 1, `"old"`)}, "false", `"old"`},
		"true, then moved": {[]protocol.JournalEntry{patchedEntry(1, "v2", "true"), entry(2, "new", "run", "completed", 1, `"new"`)}, "", `"new"`},
	} {
		for _, version := range []string{"1.0", "1.1", "1.2"} {
			inv := invocation("patched", nil, tc.journal...)
			inv.ProtocolVersion = version
			io := &fakeIO{}
			cmds := run(t, patchedWF(), inv, io)
			var values []protocol.Command
			for _, batch := range append(io.checkpoints, cmds) {
				for _, c := range batch {
					if c.Type == protocol.CommandValueRecorded {
						values = append(values, c)
					}
				}
			}
			last := cmds[len(cmds)-1]
			if last.Type != protocol.CommandRunCompleted || string(last.Output) != tc.output {
				t.Errorf("%s at %s: commands %s", name, version, show(cmds))
			}
			if tc.recorded == "" && len(values) != 0 || tc.recorded != "" && (len(values) != 1 || string(values[0].Value) != tc.recorded || values[0].StepID != "patched:v2" || values[0].Name != "patched:v2") {
				t.Errorf("%s at %s: recorded %s, want %q", name, version, show(values), tc.recorded)
			}
		}
	}
}

// Every branch asking gets the one answer, live and replayed, and another id is decided on its own.
func TestPatchedRepeatsItsAnswer(t *testing.T) {
	wf := New("repeats", func(ctx Context, _ none) ([]bool, error) {
		out := make([]bool, 4)
		err := Parallel(ctx,
			func(c Context) error { out[0] = Patched(c, "v2"); _, err := step(c, "a", 1); return err },
			func(c Context) error { out[1] = Patched(c, "v2"); return nil },
		)
		out[2], out[3] = Patched(ctx, "v2"), Patched(ctx, "v3")
		return out, err
	})
	cmds := run(t, wf, invocation("repeats", nil), &fakeIO{})
	if show(types(cmds)) != `["stepCompleted","valueRecorded","runCompleted"]` || string(cmds[2].Output) != `[true,true,true,true]` {
		t.Fatalf("live: %s", show(cmds))
	}
	cmds = run(t, wf, invocation("repeats", nil, patchedEntry(1, "v2", "false"), entry(2, "a", "run", "completed", 1, "1"), patchedEntry(3, "v3", "true")), &fakeIO{})
	if show(types(cmds)) != `["runCompleted"]` || string(cmds[0].Output) != `[false,false,false,true]` {
		t.Fatalf("replayed: %s", show(cmds))
	}
}

// A run's cancel goes to the next call that can return an error, and cleanup may ask.
func TestPatchedWhileCancelling(t *testing.T) {
	wf := New("cleanup", func(ctx Context, _ none) (string, error) {
		before := Patched(ctx, "before")
		err := Sleep(ctx, "wait", time.Hour)
		if before && Patched(ctx, "v2") {
			_, _ = step(ctx, "cleanup", "cleaned")
		}
		return "finished", err
	})
	inv := invocation("cleanup", nil)
	inv.Cancel = &protocol.Cancel{RequestedAt: time.Now(), GraceUntil: time.Now().Add(time.Minute)}
	io := &fakeIO{}
	cmds := run(t, wf, inv, io)
	if len(io.checkpoints) != 1 || show(types(io.checkpoints[0])) != `["valueRecorded","valueRecorded","stepStarted"]` ||
		show(types(cmds)) != `["stepCompleted","runFailed"]` || cmds[1].Error.Code != "workflows.cancelled" {
		t.Fatalf("checkpoints %s commands %s", show(io.checkpoints), show(cmds))
	}
}

// A step invocation answers without recording, so a step that older code planned still runs.
func TestPatchedInAStepInvocationRecordsNothing(t *testing.T) {
	inv := invocation("patched", nil, entry(1, "old", "run", "running", 0, ""))
	inv.Kind, inv.TargetStepID = protocol.InvocationStep, protocol.StepID("old", 0)
	io := &fakeIO{}
	cmds := run(t, patchedWF(), inv, io)
	if len(io.checkpoints) != 1 || show(types(io.checkpoints[0])) != `["stepStarted"]` || show(types(cmds)) != `["stepCompleted"]` || cmds[0].Name != "old" {
		t.Fatalf("checkpoints %s commands %s", show(io.checkpoints), show(cmds))
	}

	// A target that's already pending runs without waiting for the answer.
	asked := false
	wf := New("beside", func(ctx Context, _ none) (none, error) {
		return nil, Parallel(ctx,
			func(c Context) error { _, err := step(c, "a", 1); return err },
			func(c Context) error { asked = Patched(c, "v2"); return nil })
	})
	inv = invocation("beside", nil, entry(1, "a", "run", "running", 0, ""))
	inv.Kind, inv.TargetStepID = protocol.InvocationStep, protocol.StepID("a", 0)
	if cmds := run(t, wf, inv, &fakeIO{}); show(types(cmds)) != `["stepCompleted"]` || asked {
		t.Fatalf("asked %v, commands %s", asked, show(cmds))
	}
}

func TestPatchedMisuse(t *testing.T) {
	for _, id := range []string{"", "has space", "a:b", string(make([]byte, 101))} {
		wf := New("bad", func(ctx Context, _ none) (bool, error) { return Patched(ctx, id), nil })
		cmds := run(t, wf, invocation("bad", nil), &fakeIO{})
		if len(cmds) != 1 || cmds[0].Type != "runFailed" || cmds[0].Error.Code != "user" || cmds[0].Error.Name != "TypeError" {
			t.Errorf("%q: %s", id, show(cmds))
		}
	}
	// Its step ID is taken like any explicit one.
	wf := New("taken", func(ctx Context, _ none) (bool, error) {
		if _, err := step(ctx, "x", 1, WithID("patched:v2")); err != nil {
			return false, err
		}
		return Patched(ctx, "v2"), nil
	})
	cmds := run(t, wf, invocation("taken", nil), &fakeIO{})
	if last := cmds[len(cmds)-1]; last.Type != "runFailed" || last.Error.Code != "workflows.duplicate_step_name" {
		t.Errorf("taken: %s", show(cmds))
	}
	// Inside a step's function it fails the step non-retriably, as the other calls do.
	wf = New("instep", func(ctx Context, _ none) (bool, error) {
		return Run(ctx, "s", func(StepContext) (bool, error) { return Patched(ctx, "v2"), nil })
	})
	cmds = run(t, wf, invocation("instep", nil), &fakeIO{})
	if len(cmds) != 1 || cmds[0].Type != "stepFailed" || cmds[0].Retryable || cmds[0].Error.Code != "workflows.non_retriable" {
		t.Errorf("in a step: %s", show(cmds))
	}
}
