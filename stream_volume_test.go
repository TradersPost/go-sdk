package traderspost

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// The tests of this file prove how many requests a stream can make: they run the reconnect loop on a clock that ends every wait at once
// (and records it), against a gateway and a session call that fail at once, so no test sleeps and a tight loop would show as a wait
// that is too short.

// instantClock ends every wait shorter than half an hour except the hello deadline at once, and records the waits. A wait of a minute
// or more (the renewal of a session) ends at once only renewals times when that is not 0. Now moves on by step on
// every call, which is how long a connection "stays up" for the stream: the time between its first and its last reading of the clock.
type instantClock struct {
	from     time.Time // the first reading; the zero time is 2026-12-20T12:00:00Z
	step     time.Duration
	renewals int                             // how many waits of a minute or more end at once; 0 is any number
	limits   map[time.Duration]int           // how many waits of exactly this length end at once; the others of that length do not end
	gates    map[time.Duration]chan struct{} // a wait of exactly this length (within its limit) ends when the channel is closed
	mu       sync.Mutex
	calls    int64
	fired    int
	counts   map[time.Duration]int
	waits    []time.Duration
}

func (c *instantClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	from := c.from
	if from.IsZero() {
		from = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	}
	return from.Add(time.Duration(c.calls) * c.step)
}

func (c *instantClock) After(d time.Duration) (<-chan time.Time, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waits = append(c.waits, d)
	channel := make(chan time.Time, 1)
	limit, limited := c.limits[d]
	if c.counts == nil {
		c.counts = map[time.Duration]int{}
	}
	if d >= 30*time.Minute || d == streamHelloDeadline || (d >= time.Minute && c.renewals != 0 && c.fired >= c.renewals) || (limited && c.counts[d] >= limit) {
		return channel, func() {}
	}
	c.counts[d]++
	if d >= time.Minute {
		c.fired++
	}
	if gate, gated := c.gates[d]; gated {
		done := make(chan struct{})
		go func() {
			select {
			case <-gate:
				channel <- time.Time{}
			case <-done:
			}
		}()
		var once sync.Once
		return channel, func() { once.Do(func() { close(done) }) }
	}
	channel <- time.Time{}
	return channel, func() {}
}

func (c *instantClock) asked() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.waits...)
}

// scriptedConn is a socket whose reads are a list of frames and then an error, or a wait for the end of the context.
type scriptedConn struct {
	frames []map[string]any
	end    error // nil waits for the context
	n      int
}

func (c *scriptedConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	if c.n < len(c.frames) {
		encoded, _ := json.Marshal(c.frames[c.n])
		c.n++
		return websocket.MessageText, encoded, nil
	}
	if c.end == nil {
		<-ctx.Done()
		return 0, nil, ctx.Err()
	}
	return 0, nil, c.end
}
func (c *scriptedConn) Write(context.Context, websocket.MessageType, []byte) error { return nil }
func (c *scriptedConn) Close(websocket.StatusCode, string) error                   { return nil }
func (c *scriptedConn) CloseNow() error                                            { return nil }

func helloFrame() map[string]any {
	return map[string]any{"type": "hello", "ts": "2026-12-20T12:00:00Z", "session_id": "ses_1", "expires_at": "2027-12-20T12:00:00Z", "heartbeat_interval_ms": 25000}
}

// waitsOf runs a stream until it has announced n reconnects (or ended) and answers the wait of each, with the end it came to.
func waitsOf(t *testing.T, stream *Stream, n int) ([]time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var waits []time.Duration
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			return waits, err
		}
		if r, ok := message.(*ReconnectingMessage); ok {
			waits = append(waits, r.Wait)
			if len(waits) == n {
				break
			}
		}
	}
	return waits, nil
}

func dialing(conn func() StreamConn) StreamOption {
	return WithStreamDialer(func(context.Context, string, *websocket.DialOptions) (StreamConn, *http.Response, error) {
		return conn(), nil, nil
	})
}

func sessionsWithURL() *fakeSessions { return &fakeSessions{url: "wss://gateway.test/stream/market"} }

func TestEveryReconnectWaitsAtLeastASecondAndTheWaitGrowsEvenAfterACleanCloseRightAfterConnecting(t *testing.T) {
	for name, frames := range map[string][]map[string]any{"no message": nil, "a hello": {helloFrame()}} {
		clock := &instantClock{step: time.Second}
		stream := NewStream(sessionsWithURL(), MarketStream, noJitter, WithStreamClock(clock), WithStreamTimings(time.Hour, time.Hour, time.Minute),
			dialing(func() StreamConn {
				return &scriptedConn{frames: frames, end: websocket.CloseError{Code: websocket.StatusNormalClosure}}
			}))

		waits, err := waitsOf(t, stream, 7)
		want := []time.Duration{1, 2, 4, 8, 16, 30, 30}
		if err != nil || len(waits) != 7 {
			t.Fatalf("%s: %v %v", name, waits, err)
		}
		for i, wait := range waits {
			if wait != want[i]*time.Second {
				t.Errorf("%s: wait %d is %s, want %s: an immediate close must back off, not loop, and not reset after a hello", name, i+1, wait, want[i]*time.Second)
			}
		}
	}
}

func TestTheBackoffResetsOnlyAfterAConnectionStayedUpForHalfAMinute(t *testing.T) {
	clock := &instantClock{step: 31 * time.Second} // from connecting to the close, 31 s pass on the clock
	stream := NewStream(sessionsWithURL(), MarketStream, noJitter, WithStreamClock(clock), WithStreamTimings(time.Hour, time.Hour, time.Minute),
		dialing(func() StreamConn {
			return &scriptedConn{end: websocket.CloseError{Code: websocket.StatusGoingAway}}
		}))

	waits, err := waitsOf(t, stream, 4)
	if err != nil {
		t.Fatal(err)
	}
	for i, wait := range waits {
		if wait != time.Second {
			t.Errorf("wait %d is %s: after a connection that stayed up the back-off starts again at one second", i+1, wait)
		}
	}
}

func TestAGoodbyeThatAsksForAMillisecondCannotMakeATightLoop(t *testing.T) {
	clock := &instantClock{step: time.Millisecond}
	stream := NewStream(sessionsWithURL(), MarketStream, noJitter, WithStreamClock(clock), WithStreamTimings(time.Hour, time.Hour, time.Minute),
		dialing(func() StreamConn {
			goodbye := map[string]any{"type": "goodbye", "reason": "restart", "reconnect_after_ms": 1, "ts": "2026-12-20T12:00:00Z"}
			return &scriptedConn{frames: []map[string]any{helloFrame(), goodbye}, end: websocket.CloseError{Code: websocket.StatusGoingAway}}
		}))

	waits, err := waitsOf(t, stream, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i, wait := range waits {
		if wait < time.Second<<i {
			t.Errorf("wait %d is %s: a goodbye asks for the least, the back-off is the floor", i+1, wait)
		}
	}
}

func TestTheSessionCallIsRepeatedOnlyForARateLimitAServerErrorOrALostConnectionAndWaitsForRetryAfter(t *testing.T) {
	waited := func(err error) ([]time.Duration, int32, error) {
		sessions := &fakeSessions{err: err}
		stream := NewStream(sessions, MarketStream, noJitter, WithStreamClock(&instantClock{}))
		waits, ended := waitsOf(t, stream, 2)
		return waits, sessions.opens.Load(), ended
	}

	limited := NewError(429, "rate_limited", "slow down")
	limited.RetryAfter = 2 * time.Minute
	if waits, _, err := waited(limited); err != nil || len(waits) != 2 || waits[0] != 2*time.Minute || waits[1] != 2*time.Minute {
		t.Fatalf("a 429 must wait its Retry-After (2m) before the next attempt: %v %v", waits, err)
	}
	unavailable := &Error{kind: ErrServer, StatusCode: 503, RetryAfter: 90 * time.Second}
	if waits, _, err := waited(unavailable); err != nil || waits[0] != 90*time.Second {
		t.Fatalf("a 503 must wait its Retry-After (90s): %v %v", waits, err)
	}
	if waits, _, err := waited(&Error{kind: ErrConnection}); err != nil || waits[0] != time.Second {
		t.Fatalf("a lost connection waits the back-off: %v %v", waits, err)
	}
	for _, status := range []int{400, 401, 402, 403, 404, 405, 409, 422} {
		waits, opens, err := waited(&Error{StatusCode: status})
		var apiErr *Error
		if len(waits) != 0 || opens != 1 || !asError(err, &apiErr) || apiErr.StatusCode != status {
			t.Errorf("%d: the stream must stop after one session request, got %d requests, waits %v, error %v", status, opens, waits, err)
		}
	}
	if _, opens, err := waited(&Error{kind: ErrDecode, StatusCode: 200}); opens != 1 || err == nil {
		t.Errorf("an answer the client cannot read must stop the stream, got %d requests and %v", opens, err)
	}
}

func asError(err error, target **Error) bool {
	for err != nil {
		if e, ok := err.(*Error); ok {
			*target = e
			return true
		}
		unwrapped, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = unwrapped.Unwrap()
	}
	return false
}

func TestAHandshakeRefusalWaitsItsFullRetryAfterAndAClientErrorEndsTheStream(t *testing.T) {
	refused := func(status int, retryAfter string) ([]time.Duration, error) {
		stream := NewStream(sessionsWithURL(), MarketStream, noJitter, WithStreamClock(&instantClock{}),
			WithStreamDialer(func(context.Context, string, *websocket.DialOptions) (StreamConn, *http.Response, error) {
				header := http.Header{}
				if retryAfter != "" {
					header.Set("Retry-After", retryAfter)
				}
				return nil, &http.Response{StatusCode: status, Header: header}, context.DeadlineExceeded
			}))
		return waitsOf(t, stream, 2)
	}

	if waits, err := refused(429, "120"); err != nil || waits[0] != 2*time.Minute {
		t.Fatalf("a Retry-After of 120 s must be waited in full, not cut to a minute: %v %v", waits, err)
	}
	if waits, err := refused(503, time.Now().Add(5*time.Minute).UTC().Format(http.TimeFormat)); err != nil || waits[0] < 4*time.Minute {
		t.Fatalf("a Retry-After date must be honored too: %v %v", waits, err)
	}
	for _, status := range []int{400, 403, 404, 422} {
		if waits, err := refused(status, ""); err == nil || len(waits) != 0 {
			t.Errorf("%d: a refusal that a repeat cannot fix must end the stream, got waits %v error %v", status, waits, err)
		}
	}
	if waits, err := refused(502, ""); err != nil || len(waits) != 2 {
		t.Fatalf("a 502 is waited out: %v %v", waits, err)
	}
}

// opening answers sessions and announces the second one, which is the renewal of the first.
type opening struct {
	fakeSessions
	second chan struct{}
	once   sync.Once
}

func (o *opening) Open(ctx context.Context, body *CreateStreamingSessionInput, _ ...CallOption) (*StreamingSession, error) {
	session, err := o.fakeSessions.Open(ctx, body)
	if o.fakeSessions.opens.Load() == 2 {
		o.once.Do(func() { close(o.second) })
	}
	return session, err
}

func TestASessionThatEndsSoonIsRenewedAfterAWaitAndNotInALoop(t *testing.T) {
	clock := &instantClock{}
	sessions := &opening{fakeSessions: fakeSessions{url: "wss://gateway.test/stream/market"}, second: make(chan struct{})}
	// The session ends 40 s after the clock's first reading, which is sooner than the renewal lead of three minutes.
	hello := map[string]any{"type": "hello", "ts": "2026-12-20T12:00:00Z", "session_id": "ses_1", "expires_at": "2026-12-20T12:00:40Z", "heartbeat_interval_ms": 25000}
	stream := NewStream(sessions, MarketStream, noJitter, WithStreamClock(clock), WithStreamTimings(time.Hour, time.Hour, 3*time.Minute),
		dialing(func() StreamConn { return &scriptedConn{frames: []map[string]any{hello}} }))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() {
		<-sessions.second
		cancel()
	}()
	for range stream.Messages(ctx) {
	}

	found := false
	for _, wait := range clock.asked() {
		if wait < minRenewWait && wait != 0 && wait < 30*time.Minute {
			continue
		}
		if wait == 0 {
			t.Fatalf("a renewal must never be asked at once: %v", clock.asked())
		}
		found = found || wait == 20*time.Second
	}
	if !found {
		t.Fatalf("want the renewal asked after half of the 40 s that are left, got %v", clock.asked())
	}
}
