package workflows

import (
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ezgamehost/workflows-sdk-go/internal/jsonx"
	"github.com/ezgamehost/workflows-sdk-go/internal/protocol"
)

// StepOption configures one step.
type StepOption func(*stepOpts) error

type stepOpts struct {
	id      string
	retry   *protocol.RetryPolicy
	timeout time.Duration
}

// WithID gives the step an explicit ID (^[A-Za-z0-9._:-]{1,128}$) instead of one derived from
// its name and occurrence: for Run, Sleep, SleepUntil, CreateCallback and Invoke (a child run's
// ID derives from it). An explicit ID names one step for the whole run.
func WithID(id string) StepOption {
	return func(o *stepOpts) error {
		if !protocol.ValidStepIDOverride(id) {
			return argumentError("step IDs match ^[A-Za-z0-9._:-]{1,128}$; got %q", id)
		}
		o.id = id
		return nil
	}
}

// WithStepRetry sets the step's retry policy, used as given (start from DefaultRetry).
func WithStepRetry(p RetryPolicy) StepOption {
	return func(o *stepOpts) error {
		w, err := p.wire()
		if err != nil {
			return argumentError("%v", err)
		}
		o.retry = &w
		return nil
	}
}

// WithStepTimeout sets the step's timeout: 1 ms to 24 hours.
func WithStepTimeout(d time.Duration) StepOption {
	return func(o *stepOpts) error {
		if d < time.Millisecond || d > MaxStepTimeout {
			return argumentError("a step timeout is 1 ms to 24 hours, got %v", d)
		}
		o.timeout = d
		return nil
	}
}

func applyOpts(opts []StepOption) (stepOpts, error) {
	var o stepOpts
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&o); err != nil {
			return o, err
		}
	}
	return o, nil
}

// idOnly applies the options of a step that takes only WithID (a callback, a child run).
func idOnly(opts []StepOption, what string) (stepOpts, error) {
	o, err := applyOpts(opts)
	if err == nil && (o.retry != nil || o.timeout != 0) {
		err = argumentError("workflows.%s takes only WithID", what)
	}
	return o, err
}

func checkName(name string) error {
	if name == "" || len(name) > protocol.MaxStepNameBytes || strings.IndexByte(name, 0) >= 0 || !utf8.ValidString(name) {
		return argumentError("a step name is 1–256 bytes of UTF-8, without NUL")
	}
	return nil
}

// Run runs fn at least once, as a step, and records its JSON result: on replay the result is
// returned without running fn. The live result is decoded from the recorded JSON, so it equals
// what a replay returns. A failed attempt is retried by the step's policy; once it's exhausted,
// Run returns the error.
func Run[T any](ctx Context, name string, fn func(StepContext) (T, error), opts ...StepOption) (T, error) {
	var zero T
	b, err := branchOf(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkName(name); err != nil {
		return zero, err
	}
	if fn == nil {
		return zero, argumentError("workflows.Run needs a function")
	}
	o, err := applyOpts(opts)
	if err != nil {
		return zero, err
	}
	retry := b.x.defaultRetry()
	if o.retry != nil {
		retry = *o.retry
	}
	timeout := o.timeout
	if timeout == 0 {
		timeout = b.x.wf.timeout
	}
	r := b.call(&call{
		kind: kindRun, name: name, explicit: o.id, retry: retry, timeout: timeout,
		fn: func(sc StepContext) (json.RawMessage, error) {
			v, err := fn(sc)
			if err != nil {
				return nil, err
			}
			return encodeValue(v)
		},
	})
	if r.err != nil {
		return zero, r.err
	}
	return decodeInto[T](r.out)
}

// MaxSleep is the longest sleep or callback timeout: a year.
const MaxSleep = 365 * 24 * time.Hour

// Sleep suspends the workflow on a durable timer for d (at most a year).
func Sleep(ctx Context, name string, d time.Duration, opts ...StepOption) error {
	b, err := branchOf(ctx)
	if err != nil {
		return err
	}
	if d < 0 || d > MaxSleep {
		return argumentError("a sleep is 0 to 1 year, got %v", d)
	}
	return sleepUntil(b, name, b.x.now().Add(d), opts)
}

// SleepUntil suspends the workflow until t (at most a year away; a past time doesn't wait).
func SleepUntil(ctx Context, name string, t time.Time, opts ...StepOption) error {
	b, err := branchOf(ctx)
	if err != nil {
		return err
	}
	now := b.x.now()
	if t.Sub(now) > MaxSleep {
		return argumentError("a sleep is at most a year")
	}
	if t.Before(now) {
		t = now
	}
	return sleepUntil(b, name, t, opts)
}

func sleepUntil(b *branch, name string, until time.Time, opts []StepOption) error {
	if err := checkName(name); err != nil {
		return err
	}
	o, err := applyOpts(opts)
	if err != nil {
		return err
	}
	// Milliseconds, as every SDK sends them; rounded up so the sleep is never shorter.
	until = until.UTC()
	if t := until.Truncate(time.Millisecond); !t.Equal(until) {
		until = t.Add(time.Millisecond)
	}
	return b.call(&call{kind: kindSleep, name: name, explicit: o.id, until: until}).err
}

// isoMillis is Now's wire format: RFC 3339 in UTC with exactly three fractional digits
// (JavaScript's Date.toISOString), the same in every SDK.
const isoMillis = "2006-01-02T15:04:05.000Z07:00"

// Now records the current time, once: a replay returns the same time (millisecond precision).
func Now(ctx Context, name string) (time.Time, error) {
	b, err := branchOf(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if err := checkName(name); err != nil {
		return time.Time{}, err
	}
	r := b.call(&call{kind: kindValue, name: name, produce: func(x *executor) (json.RawMessage, error) {
		return jsonx.Marshal(x.now().UTC().Format(isoMillis))
	}})
	if r.err != nil {
		return time.Time{}, r.err
	}
	s, err := decodeInto[string](r.out)
	if err != nil {
		return time.Time{}, err
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, NonRetriable(err)
	}
	return t, nil
}

// UUID records a random UUID, once: a replay returns the same one.
func UUID(ctx Context, name string) (string, error) {
	b, err := branchOf(ctx)
	if err != nil {
		return "", err
	}
	if err := checkName(name); err != nil {
		return "", err
	}
	r := b.call(&call{kind: kindValue, name: name, produce: func(x *executor) (json.RawMessage, error) {
		id, err := newUUIDv4(x.rand)
		if err != nil {
			return nil, err
		}
		return jsonx.Marshal(id)
	}})
	if r.err != nil {
		return "", r.err
	}
	return decodeInto[string](r.out)
}

// patchedPrefix starts the step ID and name of Patched's records.
const patchedPrefix = "patched:"

// Patched guards a change to a workflow's code: it answers true on the new path, and false for a
// run that already went past this point on older code. The first call with an id
// (^[A-Za-z0-9._-]{1,100}$) records the answer; replays and later calls with that id return it. It
// works while cancelling too. It returns no error, so misuse (an invalid id, a call inside a step's
// function) panics, which fails the run or the step.
func Patched(ctx Context, id string) bool {
	b, err := branchOf(ctx)
	if err != nil {
		panic(misuse{err})
	}
	if !protocol.ValidPatchID(id) {
		panic(misuse{argumentError("a patch id matches ^[A-Za-z0-9._-]{1,100}$; got %q", id)})
	}
	stepID := patchedPrefix + id
	r := b.call(&call{kind: kindPatched, name: stepID, explicit: stepID, produce: func(x *executor) (json.RawMessage, error) {
		return jsonx.Marshal(!x.unclaimed())
	}})
	if r.err != nil {
		panic(misuse{r.err})
	}
	patched, err := decodeInto[bool](r.out)
	if err != nil {
		panic(misuse{err})
	}
	return patched
}

// Callback is a single-use callback: POSTing JSON to URL completes it, once. Token is its only
// credential; treat both as secrets.
type Callback struct {
	URL, Token string
	stepID     string
}

// CreateCallback creates a callback whose timeout (1 second to 1 year) starts now. The callback
// is recorded before CreateCallback returns, so the URL can be handed out at once (in a step).
// Wait for it with WaitCallback.
func CreateCallback(ctx Context, name string, timeout time.Duration, opts ...StepOption) (*Callback, error) {
	b, err := branchOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkName(name); err != nil {
		return nil, err
	}
	if timeout < time.Second || timeout > MaxSleep {
		return nil, argumentError("a callback timeout is 1 second to 1 year, got %v", timeout)
	}
	o, err := idOnly(opts, "CreateCallback")
	if err != nil {
		return nil, err
	}
	c := &call{kind: kindCallbackCreate, name: name, explicit: o.id, timeoutMs: timeout.Milliseconds()}
	r := b.call(c)
	if r.err != nil {
		return nil, r.err
	}
	var v struct{ URL, Token string }
	if err := json.Unmarshal(r.out, &v); err != nil {
		return nil, NonRetriable(err)
	}
	return &Callback{URL: v.URL, Token: v.Token, stepID: c.stepID}, nil
}

// WaitCallback suspends until the callback is completed, and returns its JSON body decoded into
// T; or it returns an error matching ErrCallbackTimeout once the timeout passes.
func WaitCallback[T any](ctx Context, cb *Callback) (T, error) {
	var zero T
	b, err := branchOf(ctx)
	if err != nil {
		return zero, err
	}
	if cb == nil || cb.stepID == "" {
		return zero, argumentError("WaitCallback needs a callback from CreateCallback")
	}
	r := b.call(&call{kind: kindCallbackWait, stepID: cb.stepID})
	if r.err != nil {
		return zero, r.err
	}
	return decodeInto[T](r.out)
}

// Invoke starts a child run of workflow (in the same app) with input (JSON, at most 1 MiB; nil
// for none) and waits for it: it returns the child's output, or an error matching ErrChildFailed
// whose cause is the child's error.
func Invoke[T any](ctx Context, name, workflow string, input any, opts ...StepOption) (T, error) {
	var zero T
	b, err := branchOf(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkName(name); err != nil {
		return zero, err
	}
	if !protocol.ValidWorkflowName(workflow) {
		return zero, argumentError("%q isn't a workflow name (^[A-Za-z0-9_-]{1,64}$)", workflow)
	}
	var in json.RawMessage // no input: the field is omitted, as in every SDK
	if input != nil {
		in, err = jsonx.Marshal(input)
		if err != nil {
			return zero, argumentError("a child's input must be JSON: %v", err)
		}
		if len(in) > protocol.MaxOutputBytes {
			return zero, argumentError("a child's input is at most 1 MiB of JSON, got %d bytes", len(in))
		}
		if string(in) == "null" {
			in = nil
		}
	}
	o, err := idOnly(opts, "Invoke")
	if err != nil {
		return zero, err
	}
	r := b.call(&call{kind: kindInvoke, name: name, explicit: o.id, workflow: workflow, input: in})
	if r.err != nil {
		return zero, r.err
	}
	return decodeInto[T](r.out)
}

// MaxMessageWait is the longest WaitForMessage timeout: 30 days.
const MaxMessageWait = 30 * 24 * time.Hour

// WaitForMessageOptions: QueueID is the queue's ID (a lowercase UUID, not its que_ slug); Key is
// the correlation attribute's value to wait for (^[A-Za-z0-9_.:-]{1,256}$); Timeout is 1 second
// to 30 days.
type WaitForMessageOptions struct {
	QueueID string
	Key     string
	Timeout time.Duration
}

// ReceivedMessage is the queue message a wait received. GroupID and Seq are FIFO queues' only.
type ReceivedMessage struct {
	MessageID  string            `json:"messageId"`
	Body       string            `json:"body"`
	Attributes map[string]string `json:"attributes"`
	SentAt     time.Time         `json:"sentAt"`
	QueueID    string            `json:"queueId"`
	GroupID    string            `json:"groupId,omitempty"`
	Seq        string            `json:"seq,omitempty"`
}

// WaitForMessage suspends the workflow until a message for o.Key arrives on the queue (protocol
// 1.2): the queue's workflow subscription in resume mode delivers each message whose correlation
// attribute equals the key to every run waiting on (queue, key). It returns the message and true,
// or ok false (and no error) once the timeout passes without one. It takes only WithID.
func WaitForMessage(ctx Context, name string, o WaitForMessageOptions, opts ...StepOption) (ReceivedMessage, bool, error) {
	b, err := branchOf(ctx)
	if err != nil {
		return ReceivedMessage{}, false, err
	}
	if err := checkName(name); err != nil {
		return ReceivedMessage{}, false, err
	}
	if !protocol.ValidQueueID(o.QueueID) {
		return ReceivedMessage{}, false, argumentError("WaitForMessage needs the queue's ID (a lowercase UUID, not its que_ slug), got %q", o.QueueID)
	}
	if !protocol.ValidMessageKey(o.Key) {
		return ReceivedMessage{}, false, argumentError("WaitForMessage's key matches ^[A-Za-z0-9_.:-]{1,256}$, got %q", o.Key)
	}
	if o.Timeout < time.Second || o.Timeout > MaxMessageWait {
		return ReceivedMessage{}, false, argumentError("a message wait's timeout is 1 second to 30 days, got %v", o.Timeout)
	}
	so, err := idOnly(opts, "WaitForMessage")
	if err != nil {
		return ReceivedMessage{}, false, err
	}
	r := b.call(&call{kind: kindMessage, name: name, explicit: so.id, queueID: o.QueueID, key: o.Key, timeoutMs: o.Timeout.Milliseconds()})
	if r.err != nil {
		return ReceivedMessage{}, false, r.err
	}
	if len(r.out) == 0 || string(r.out) == "null" {
		return ReceivedMessage{}, false, nil
	}
	var m ReceivedMessage
	if err := json.Unmarshal(r.out, &m); err != nil {
		return ReceivedMessage{}, false, NonRetriable(err)
	}
	return m, true, nil
}

// InboxMessage is a message sent to the run (Client.Send), its JSON body decoded into T.
type InboxMessage[T any] struct {
	ID     string    `json:"id"`
	Body   T         `json:"body"`
	SentAt time.Time `json:"sentAt"`
}

// Receive takes the run's unread messages of that name (^[A-Za-z0-9_.-]{1,64}$), oldest first,
// without waiting: none is an empty slice. They're recorded as a step, so a replay returns the
// same ones. It returns at most 1 MiB of messages; the rest stay unread for the next call.
//
// If one body doesn't decode into T, the whole call returns an error (non-retriable), on every
// replay too: the messages have been taken. When senders may differ, take json.RawMessage and
// decode each body.
func Receive[T any](ctx Context, name string) ([]InboxMessage[T], error) {
	b, err := branchOf(ctx)
	if err != nil {
		return nil, err
	}
	if !protocol.ValidInboxName(name) {
		return nil, argumentError("a message name matches ^[A-Za-z0-9_.-]{1,64}$; got %q", name)
	}
	r := b.call(&call{kind: kindReceive, name: name})
	if r.err != nil {
		return nil, r.err
	}
	return decodeInto[[]InboxMessage[T]](r.out)
}

// Parallel runs each branch concurrently and returns once every branch has returned: nil, the
// one error, or the errors joined in branch order. Steps the branches reach together are planned
// together and run as separate step invocations. Each branch must call steps with the Context
// it receives.
func Parallel(ctx Context, branches ...func(Context) error) error {
	b, err := branchOf(ctx)
	if err != nil {
		return err
	}
	for _, fn := range branches {
		if fn == nil {
			return argumentError("Parallel's branches can't be nil")
		}
	}
	return b.call(&call{kind: kindGroup, branches: branches}).err
}

// All runs each branch concurrently, like Parallel, but returns at the first error (the
// branch's, as returned; the other branches keep running, as Race's losers do), or nil once every
// branch has returned. It's Promise.all and asyncio.gather: use it when a failure should stop
// the workflow at once, for example to run cleanup while siblings are still in flight.
func All(ctx Context, branches ...func(Context) error) error {
	b, err := branchOf(ctx)
	if err != nil {
		return err
	}
	for _, fn := range branches {
		if fn == nil {
			return argumentError("All's branches can't be nil")
		}
	}
	return b.call(&call{kind: kindGroup, branches: branches, failFast: true}).err
}

// Race runs each branch concurrently and returns the index and error of the first to return,
// in the order the engine recorded their steps, so a replay picks the same winner. The other
// branches keep running and may still record steps.
func Race(ctx Context, branches ...func(Context) error) (int, error) {
	b, err := branchOf(ctx)
	if err != nil {
		return -1, err
	}
	if len(branches) == 0 {
		return -1, argumentError("Race needs at least one branch")
	}
	for _, fn := range branches {
		if fn == nil {
			return -1, argumentError("Race's branches can't be nil")
		}
	}
	r := b.call(&call{kind: kindGroup, branches: branches, race: true})
	return r.winner, r.err
}
