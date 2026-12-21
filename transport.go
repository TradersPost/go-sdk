package traderspost

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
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
	sent := request.WithContext(ctx)

	response, err := t.base.RoundTrip(sent)
	if err != nil {
		cancel()
		return nil, &unanswered{error: err, repeatable: outcomeOf(request, nil, err).repeatable(), unknown: outcomeOf(request, nil, err).outcomeUnknown(), key: request.Header.Get("Idempotency-Key")}
	}
	// The request as it was sent, with its key: the Error reads it.
	response.Request = sent
	response.Body = &cancelOnClose{ReadCloser: response.Body, cancel: cancel}
	return response, nil
}

// tryOutcome is what one try of a call came to: the one input of repeatable, which decides what Error.Retryable advises. The client
// itself never repeats a call.
type tryOutcome struct {
	// write is true for a method that changes something; broker is true for a write the API never repeats (neverRepeat).
	write, broker bool
	// status and header are those of the answer; err is the failure when there was none.
	status int
	header http.Header
	err    error
	// unknown says whether the body of a 503 has outcome_unknown: true.
	unknown func() bool
}

func outcomeOf(request *http.Request, response *http.Response, err error) tryOutcome {
	a := tryOutcome{write: isWrite(request.Method), err: err}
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
		return !a.write || failedBeforeSending(a.err)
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
// DNS lookup and the TLS handshake. A reset or a timeout after the request was written is not one.
func failedBeforeSending(err error) bool {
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
	return strings.Contains(err.Error(), "tls: ")
}

// outcomeUnknown says whether a write may have been applied with no definitive answer: it failed after it was sent (a timeout, a reset, a
// stalled body, a cancelled context) or the status is one that does not say (408, a bare 502, 503 or 504). Never for a read, for a 4xx
// other than 408, for a failure before the request was sent, or for what repeatable advises repeating. For an order or position write
// (neverRepeat) it is any 5xx and a 408.
func (a tryOutcome) outcomeUnknown() bool {
	if !a.write || a.repeatable() {
		return false
	}
	if a.err != nil {
		return !failedBeforeSending(a.err)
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
