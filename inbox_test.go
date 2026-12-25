package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ezgamehost/workflows-sdk-go/internal/live"
	"github.com/ezgamehost/workflows-sdk-go/internal/protocol"
)

const inboxMessages = `[{"id":"m1","body":{"text":"look at the deploy"},"sentAt":"2026-12-24T09:00:00.123Z"},{"id":"m2","body":{"text":"stop"},"sentAt":"2026-12-24T09:00:01.000Z"}]`

type note struct {
	Text string `json:"text"`
}

func inboxWF(got *[]InboxMessage[note]) Workflow {
	return New("inbox", func(ctx Context, _ none) (int, error) {
		if _, err := step(ctx, "work", 1); err != nil {
			return 0, err
		}
		ms, err := Receive[note](ctx, "message")
		*got = ms
		return len(ms), err
	})
}

func TestReceiveTakesTheMessagesAfterACheckpoint(t *testing.T) {
	var got []InboxMessage[note]
	var before int
	io := &fakeIO{}
	io.receive = func(protocol.ReceiveRequest) (json.RawMessage, error) {
		before = len(io.checkpoints)
		return json.RawMessage(inboxMessages), nil
	}
	cmds := run(t, inboxWF(&got), invocation("inbox", nil), io)
	if before != 2 || show(types(io.checkpoints[1])) != `["stepCompleted"]` || len(io.receives) != 1 ||
		io.receives[0] != (protocol.ReceiveRequest{StepID: protocol.StepID("message", 0), Name: "message"}) {
		t.Fatalf("checkpoints %s, %d before the receive; receives %s", show(io.checkpoints), before, show(io.receives))
	}
	// The engine recorded the step: no command for it.
	if show(types(cmds)) != `["runCompleted"]` || string(cmds[0].Output) != "2" {
		t.Fatalf("commands %s", show(cmds))
	}
	if got[0].ID != "m1" || got[0].Body.Text != "look at the deploy" || !got[0].SentAt.Equal(time.Date(2026, 12, 24, 9, 0, 0, 123e6, time.UTC)) || got[1].Body.Text != "stop" {
		t.Fatalf("%+v", got)
	}

	// Nothing pending: no checkpoint. No messages: an empty slice.
	io = &fakeIO{}
	work := entry(1, "work", "run", "completed", 1, "1")
	cmds = run(t, inboxWF(&got), invocation("inbox", nil, work), io)
	if len(io.checkpoints) != 0 || len(io.receives) != 1 || string(cmds[0].Output) != "0" || got == nil {
		t.Fatalf("checkpoints %s receives %s commands %s", show(io.checkpoints), show(io.receives), show(cmds))
	}

	// Replayed: the recorded messages, without asking.
	io = &fakeIO{}
	cmds = run(t, inboxWF(&got), invocation("inbox", nil, work, entry(2, "message", "value", "completed", 1, inboxMessages)), io)
	if len(io.receives) != 0 || string(cmds[0].Output) != "2" || got[1].ID != "m2" {
		t.Fatalf("receives %s commands %s", show(io.receives), show(cmds))
	}
}

func TestReceiveStopsWhenItIsntTaken(t *testing.T) {
	var got []InboxMessage[note]
	for _, answer := range []error{live.ErrSuperseded, &live.CheckpointFailed{Code: "checkpoint_failed"}} {
		io := &fakeIO{receive: func(protocol.ReceiveRequest) (json.RawMessage, error) { return nil, answer }}
		inv := invocation("inbox", nil, entry(1, "work", "run", "completed", 1, "1"))
		if _, err := execute(context.Background(), inv, inboxWF(&got).definition(), io, execOptions{Deadline: inv.Deadline}); !errors.Is(err, answer) {
			t.Fatal(err)
		}
	}
	// A checkpoint that isn't taken: the messages aren't asked for.
	io := &fakeIO{answer: func(seq int) error {
		if seq == 2 {
			return live.ErrSuperseded
		}
		return nil
	}}
	inv := invocation("inbox", nil)
	if _, err := execute(context.Background(), inv, inboxWF(&got).definition(), io, execOptions{Deadline: inv.Deadline}); !errors.Is(err, live.ErrSuperseded) || len(io.receives) != 0 {
		t.Fatalf("%v, receives %s", err, show(io.receives))
	}
}

func TestReceiveIsRefusedWhileCancellingAndPendingInAStep(t *testing.T) {
	var refused error
	wf := New("late", func(ctx Context, _ none) (int, error) {
		err := Sleep(ctx, "wait", time.Hour)
		_, refused = Receive[note](ctx, "message")
		return 0, err
	})
	inv := invocation("late", nil, entry(1, "wait", "sleep", "sleeping", 1, ""))
	inv.Cancel = &protocol.Cancel{RequestedAt: time.Now(), GraceUntil: time.Now().Add(time.Minute)}
	io := &fakeIO{}
	if cmds := run(t, wf, inv, io); !errors.Is(refused, ErrCancelled) || len(io.receives) != 0 || show(types(cmds)) != `["runFailed"]` {
		t.Fatalf("%v, receives %s, commands %s", refused, show(io.receives), show(cmds))
	}

	var got []InboxMessage[note]
	inv = invocation("inbox", nil, entry(1, "work", "run", "completed", 1, "1"))
	inv.Kind, inv.TargetStepID = protocol.InvocationStep, protocol.StepID("later", 0)
	io = &fakeIO{}
	if cmds := run(t, inboxWF(&got), inv, io); len(cmds) != 0 || len(io.receives) != 0 {
		t.Fatalf("receives %s commands %s", show(io.receives), show(cmds))
	}
}

// The messages stay unread, and the next invocation carries the cancel to the workflow.
func TestReceiveTakesNothingAfterAHeartbeatCancel(t *testing.T) {
	cancelled := make(chan struct{})
	wf := New("stopped", func(ctx Context, _ none) (any, error) {
		if _, err := Run(ctx, "work", func(sc StepContext) (int, error) {
			close(cancelled)
			<-sc.Done()
			return 1, nil
		}); err != nil {
			return nil, err
		}
		return Receive[note](ctx, "message")
	})
	io := &fakeIO{}
	cmds := run(t, wf, invocation("stopped", nil), io, func(o *execOptions) { o.Cancelled = cancelled })
	if show(types(cmds)) != `["stepCompleted"]` || len(io.receives) != 0 {
		t.Fatalf("receives %s commands %s", show(io.receives), show(cmds))
	}
}

func TestReceiveMisuse(t *testing.T) {
	wf := New("bad", func(ctx Context, _ none) (any, error) { return Receive[note](ctx, "has space") })
	if cmds := run(t, wf, invocation("bad", nil), &fakeIO{}); len(cmds) != 1 || cmds[0].Type != "runFailed" || cmds[0].Error.Name != "TypeError" {
		t.Fatalf("name: %s", show(cmds))
	}
	wf = New("shape", func(ctx Context, _ none) (any, error) { return Receive[int](ctx, "message") })
	if cmds := run(t, wf, invocation("shape", nil, entry(1, "message", "value", "completed", 1, inboxMessages)), &fakeIO{}); len(cmds) != 1 || cmds[0].Type != "runFailed" || cmds[0].Error.Code != "workflows.non_retriable" {
		t.Fatalf("body: %s", show(cmds))
	}
}

func TestSendResendsTheSameMessage(t *testing.T) {
	c, reqs := apiServer(t, func(n int, _ *http.Request, w http.ResponseWriter) {
		switch n {
		case 1:
			w.WriteHeader(503)
		case 4:
			w.WriteHeader(409)
			_, _ = w.Write([]byte(`{"error":{"code":"inbox_full","message":"100 unread"}}`))
		default:
			w.WriteHeader(201)
			_, _ = w.Write([]byte(`{"id":"m1","name":"message","sentAt":"2026-12-24T09:00:00.123Z"}`))
		}
	})
	ctx := context.Background()
	m, err := c.Send(ctx, "r1", "message", note{"stop"}, SendOptions{IdempotencyKey: "slack-1"})
	if err != nil || *m != (SentRunMessage{ID: "m1", Name: "message", SentAt: "2026-12-24T09:00:00.123Z"}) {
		t.Fatalf("%+v %v", m, err)
	}
	if _, err = c.Send(ctx, "r1", "message", nil, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	rs := *reqs
	if len(rs) != 3 || rs[0].path != projectPath+"/runs/r1/messages" || rs[0].method != http.MethodPost || rs[0].body != `{"body":{"text":"stop"},"name":"message"}` ||
		rs[1].body != rs[0].body || rs[0].key != "slack-1" || rs[1].key != "slack-1" || rs[2].body != `{"body":null,"name":"message"}` || rs[2].key == "" {
		t.Fatalf("%+v", rs)
	}
	var ae *APIError
	if _, err = c.Send(ctx, "r1", "message", 1, SendOptions{}); !errors.As(err, &ae) || ae.Code != "inbox_full" || len(*reqs) != 4 {
		t.Fatal(err)
	}
}
