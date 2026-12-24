package traderspost

import (
	"context"
	"net/http"
	"time"
)

// CallOption changes one call: the last arguments of every method of the client (`client.Orders.Create(ctx, id, input, nil, traderspost.WithTimeout(5*time.Second))`).
// A call has no option for retries, ever: the client never retries. Cancelling a call is the context, as everywhere in Go.
type CallOption interface {
	applyCall(*callSettings)
}

type callSettings struct {
	timeout        time.Duration
	timeoutSet     bool
	idempotencyKey string
	headers        http.Header
	onResponse     func(ResponseInfo)
}

type callSettingsKey struct{}

type callOptionFunc func(*callSettings)

func (f callOptionFunc) applyCall(s *callSettings) { f(s) }

// timeoutOption is both the Option of a client and the CallOption of one call: WithTimeout.
type timeoutOption time.Duration

func (o timeoutOption) apply(s *settings)         { s.timeout = time.Duration(o) }
func (o timeoutOption) applyCall(s *callSettings) { s.timeout, s.timeoutSet = time.Duration(o), true }

// WithIdempotencyKey sends this key with a write instead of the random one the client makes. It is for repeating a write whose outcome
// is unknown (Error.OutcomeUnknown) with the same key, so that it is done once: Error.IdempotencyKey is the key that was sent. It wins
// over IdempotencyKey in the params of the call. A read and a preview refuse a key (ErrInvalidArgument, nothing is sent).
func WithIdempotencyKey(key string) CallOption {
	return callOptionFunc(func(s *callSettings) { s.idempotencyKey = key })
}

// WithHeaders adds request headers to the call (a trace id, for example). A call that sets Authorization, Content-Type, Accept, User-Agent,
// Idempotency-Key or X-Idempotency-Key is refused with ErrInvalidArgument before anything is sent: use WithIdempotencyKey for the key.
func WithHeaders(headers http.Header) CallOption {
	return callOptionFunc(func(s *callSettings) {
		if s.headers == nil {
			s.headers = http.Header{}
		}
		for name, values := range headers {
			for _, value := range values {
				s.headers.Add(name, value)
			}
		}
	})
}

// WithOnResponse calls f with the status, the headers and the request id of the final answer of the call (also an error answer), before the
// call returns. It is called once per call, and never when the call got no answer.
func WithOnResponse(f func(ResponseInfo)) CallOption {
	return callOptionFunc(func(s *callSettings) { s.onResponse = f })
}

// withCall puts the options of a call on its context, where the transport and recordResponse read them.
func withCall(ctx context.Context, options []CallOption) context.Context {
	if len(options) == 0 {
		return ctx
	}
	var s callSettings
	if previous, ok := ctx.Value(callSettingsKey{}).(*callSettings); ok {
		s = *previous
	}
	for _, option := range options {
		if option != nil {
			option.applyCall(&s)
		}
	}
	return context.WithValue(ctx, callSettingsKey{}, &s)
}

// outsideTheCall is ctx for the caller's own code that runs during a call (the TokenProvider): it ends when ctx ends, and a call made
// with it takes none of the options of this one, writes no answer into its CaptureResponse and is not counted as an order of it.
func outsideTheCall(ctx context.Context) context.Context {
	for _, key := range []any{callSettingsKey{}, responseInfoKey{}, neverRepeatKey{}} {
		ctx = context.WithValue(ctx, key, nil)
	}
	return ctx
}

func callOf(ctx context.Context) *callSettings {
	s, _ := ctx.Value(callSettingsKey{}).(*callSettings)
	return s
}

// protectedHeaders are the headers the client owns: WithHeaders refuses them.
var protectedHeaders = map[string]bool{"Authorization": true, "Content-Type": true, "Accept": true, "User-Agent": true, "Idempotency-Key": true, "X-Idempotency-Key": true}
