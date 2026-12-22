package traderspost

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
)

func jsonUnmarshalProblem(body []byte, problem *Problem) error {
	return json.Unmarshal(body, problem)
}

// transport is the http.RoundTripper the client sends everything through. It never repeats a request: it gives every write an
// Idempotency-Key (a random UUID, unless the request has one already), limits each request to the timeout (the answer and its body
// together), and marks a failure to get an answer so that the Error can say whether repeating is safe and which key was sent. What
// to do after a failure is the caller's decision.
type transport struct {
	base    http.RoundTripper
	timeout time.Duration
	// provider is the TokenProvider of the client, nil with a fixed token.
	provider TokenProvider
	// deadline limits a context to d; context.WithTimeout unless a test stands in (see settings.deadline).
	deadline func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc)
}

func errKeyNotAllowed(request *http.Request) error {
	what := "a read"
	if isWrite(request.Method) {
		what = "a preview (dry run)"
	}
	return &Error{kind: ErrInvalidArgument, Message: "an Idempotency-Key cannot be sent with " + what + ": only a write that is not a preview takes one"}
}

func (t *transport) RoundTrip(original *http.Request) (*http.Response, error) {
	request := original.Clone(original.Context())
	timeout := t.timeout
	// A key belongs to a write that is not a preview: a read or a dry run is refused one, however it was given (WithIdempotencyKey or
	// the params of the call), before anything is sent.
	keyed := isWrite(request.Method) && request.URL.Query().Get("dry_run") != "true"
	if call := callOf(request.Context()); call != nil {
		for name, values := range call.headers {
			if protectedHeaders[http.CanonicalHeaderKey(name)] {
				return nil, &Error{kind: ErrInvalidArgument, Message: "the header " + http.CanonicalHeaderKey(name) + " belongs to the client and cannot be set per call (Idempotency-Key is WithIdempotencyKey)"}
			}
			request.Header.Del(name)
			for _, value := range values {
				request.Header.Add(name, value)
			}
		}
		if call.timeoutSet {
			timeout = call.timeout
		}
		if call.idempotencyKey != "" {
			if keyed {
				request.Header.Set("Idempotency-Key", call.idempotencyKey)
			} else {
				return nil, errKeyNotAllowed(request)
			}
		}
	}
	if !keyed && request.Header.Get("Idempotency-Key") != "" {
		return nil, errKeyNotAllowed(request)
	}
	if keyed && request.Header.Get("Idempotency-Key") == "" {
		request.Header.Set("Idempotency-Key", newIdempotencyKey())
	}

	ctx, cancel := request.Context(), context.CancelFunc(func() {})
	if timeout > 0 {
		limit := t.deadline
		if limit == nil {
			limit = context.WithTimeout
		}
		ctx, cancel = limit(ctx, timeout)
	}
	if t.provider != nil && request.Header.Get("Authorization") == "Bearer "+providerPlaceholder {
		token, err := t.provider(ctx)
		if token = strings.TrimSpace(token); err != nil || token == "" || strings.ContainsFunc(token, unicode.IsControl) {
			cancel()
			return nil, &Error{kind: ErrConfiguration, Message: "the token provider gave no token, so nothing was sent", cause: err, noToken: true}
		}
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if request.Body != nil && outcomeOf(request, nil, nil).broker {
		if err := leaveOutNulls(request); err != nil {
			cancel()
			return nil, err
		}
	}
	// Whether a connection was ever got (the TLS handshake included): without one nothing was written.
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }})

	response, err := t.base.RoundTrip(onceOnly(request.WithContext(ctx)))
	if err != nil {
		cancel()
		outcome := outcomeOf(request, nil, err)
		outcome.connected = connected.Load()
		return nil, &unanswered{error: err, repeatable: outcome.repeatable(), unknown: outcome.outcomeUnknown(), key: request.Header.Get("Idempotency-Key")}
	}
	// The request as it was sent, with its key: the Error reads it.
	response.Request = request.WithContext(ctx)
	response.Body = &cancelOnClose{ReadCloser: response.Body, cancel: cancel}
	return response, nil
}

// onceOnly is the request as it goes to the base transport. net/http takes a request with an Idempotency-Key header for one it may send
// again by itself when a reused connection dies before the answer, and the client never repeats a request. It looks the header up by its
// canonical name only, so the key goes under the lower case one, which is the same header on the wire.
func onceOnly(request *http.Request) *http.Request {
	key := request.Header.Get("Idempotency-Key")
	if key == "" {
		return request
	}
	sent := request.Clone(request.Context())
	sent.Header.Del("Idempotency-Key")
	sent.Header["idempotency-key"] = []string{key}
	return sent
}

// leaveOutNulls rewrites the body of an order without its null members: a member set to null and one left unset are the same order, so a
// repeat with its Idempotency-Key sends the same bytes. (In a strategy setting null does say something, and it is not touched.)
func leaveOutNulls(request *http.Request) error {
	decoder := json.NewDecoder(request.Body)
	decoder.UseNumber()
	var body any
	err := decoder.Decode(&body)
	_ = request.Body.Close()
	if err != nil {
		return fmt.Errorf("traderspost: the body of the order cannot be read back: %w", err)
	}
	encoded, err := json.Marshal(withoutNulls(body))
	if err != nil {
		return fmt.Errorf("traderspost: the body of the order cannot be written: %w", err)
	}
	request.ContentLength = int64(len(encoded))
	request.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(encoded)), nil }
	request.Body, _ = request.GetBody()
	return nil
}

func withoutNulls(value any) any {
	switch value := value.(type) {
	case map[string]any:
		for name, member := range value {
			if member == nil {
				delete(value, name)
			} else {
				value[name] = withoutNulls(member)
			}
		}
	case []any:
		for i, member := range value {
			value[i] = withoutNulls(member)
		}
	}
	return value
}

// tryOutcome is what one try of a call came to: the one input of repeatable, which decides what Error.Retryable advises. The client
// itself never repeats a call.
type tryOutcome struct {
	// write is true for a method that changes something; broker is true for a write the API never repeats (neverRepeat).
	write, broker bool
	// preview is true for a dry run, which changes nothing: its outcome is never unknown.
	preview bool
	// status and header are those of the answer; err is the failure when there was none.
	status int
	header http.Header
	err    error
	// connected says, of a failure without an answer, whether a connection was got before it.
	connected bool
	// unknown says whether the body of a 503 has outcome_unknown: true.
	unknown func() bool
}

func outcomeOf(request *http.Request, response *http.Response, err error) tryOutcome {
	a := tryOutcome{write: isWrite(request.Method), err: err, preview: request.URL.Query().Get("dry_run") == "true"}
	a.broker, _ = request.Context().Value(neverRepeatKey{}).(bool)
	a.broker = a.broker && a.write
	if response != nil {
		a.status, a.header = response.StatusCode, response.Header
	}
	return a
}

// repeatable says whether sending the same call again is safe, which is the advice of Error.Retryable. A read is safe to repeat after a 429, 502, 503 or 504 and after any failure
// to get an answer (a timeout included). A write is safe to repeat only where it is certain that nothing was done twice, or that the API
// said to wait and try again: after a 429, after a 503 that has a Retry-After and does not say the outcome is unknown or the key
// kept, and after a failure that happened before the request was sent (no connection, no DNS answer, no TLS handshake). A write
// the API never repeats (an order or a position) is safe to repeat after a 429 and a failure before the request was sent only. A missed
// write is better than a duplicated one: a bare 502, a 503 without Retry-After, a 504, a timeout and a reset end the call.
func (a tryOutcome) repeatable() bool {
	if a.err != nil {
		return !a.write || failedBeforeSending(a.err, a.connected)
	}
	switch a.status {
	case http.StatusTooManyRequests:
		return true
	case http.StatusServiceUnavailable:
		return !a.write || (!a.broker && a.header.Get("Retry-After") != "" && !strings.EqualFold(a.header.Get("Idempotency-Key-Kept"), "true") && !a.unknown())
	case http.StatusBadGateway, http.StatusGatewayTimeout:
		return !a.write
	}
	return false
}

// isKeyInProgress is true for the 409 of a key in progress or kept: it does not say whether the first call was applied.
func isKeyInProgress(status int, body []byte) bool {
	var problem struct {
		Code string `json:"code"`
	}
	return status == http.StatusConflict && json.Unmarshal(body, &problem) == nil && problem.Code == "idempotency_in_progress"
}

func bodySaysOutcomeUnknown(body []byte) bool {
	var problem struct {
		OutcomeUnknown bool `json:"outcome_unknown"`
	}
	return json.Unmarshal(body, &problem) == nil && problem.OutcomeUnknown
}

// unanswered is the error of a request that got no answer, marked with whether repeating the call is safe (see tryOutcome.repeatable)
// and the Idempotency-Key that was sent. The Error of the call reads the marks; an error without them is not repeatable.
type unanswered struct {
	error
	repeatable bool
	unknown    bool
	key        string
}

func (e *unanswered) Unwrap() error { return e.error }

// failedBeforeSending is true for an error that happened before the request was written: the dial (connection refused, no route), the
// DNS lookup and the TLS handshake. A reset, a timeout or a TLS failure after the request was written is not one: connected says a
// connection was got, after which an error that only names TLS may have come while the answer was awaited.
func failedBeforeSending(err error, connected bool) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return true
	}
	return !connected && strings.Contains(err.Error(), "tls: ")
}

// outcomeUnknown says whether a write may have been applied with no definitive answer: it failed after it was sent (a timeout, a reset, a
// stalled body, a cancelled context) or the status is one that does not say (408, a bare 502, 503 or 504). Never for a read, for a 4xx
// other than 408, for a failure before the request was sent, or for what repeatable advises repeating. For an order or position write
// (neverRepeat) it is any 5xx and a 408.
func (a tryOutcome) outcomeUnknown() bool {
	if !a.write || a.preview || a.repeatable() {
		return false
	}
	if a.err != nil {
		return !failedBeforeSending(a.err, a.connected)
	}
	// An order or position write may have reached the broker whatever the 5xx says (Retry-After and the body included).
	if a.broker && (a.status >= 500 || a.status == http.StatusRequestTimeout) {
		return true
	}
	switch a.status {
	case http.StatusRequestTimeout, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func isWrite(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return false
	}
	return true
}

// newIdempotencyKey is a random UUID (version 4).
func newIdempotencyKey() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("traderspost: no randomness for an Idempotency-Key: %v", err))
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// cancelOnClose ends the context of an attempt (and so its timeout) when the answer has been read.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
