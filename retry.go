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
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	maxBackoff    = 8 * time.Second
	maxRetryAfter = 30 * time.Second
	baseBackoff   = 500 * time.Millisecond
)

func jsonUnmarshalProblem(body []byte, problem *Problem) error {
	return json.Unmarshal(body, problem)
}

// retryTransport is the http.RoundTripper the client sends everything through. It gives every write an Idempotency-Key (a random
// UUID, the same on every retry of the call, unless the request has one already), limits each attempt to the timeout, and retries a
// 429, 502, 503 or 504 and a request that got no answer, for reads, and for writes only where nothing can have been done (see again),
// with an exponential backoff with jitter that waits at least as long as the Retry-After of the answer. The key stays the same.
type retryTransport struct {
	base       http.RoundTripper
	maxRetries int
	timeout    time.Duration
	// delay replaces the base of the backoff (tests).
	delay time.Duration
}

func (t *retryTransport) RoundTrip(original *http.Request) (*http.Response, error) {
	request := original.Clone(original.Context())
	if isWrite(request.Method) && request.Header.Get("Idempotency-Key") == "" {
		request.Header.Set("Idempotency-Key", newIdempotencyKey())
	}
	canReplay := request.Body == nil || request.Body == http.NoBody || request.GetBody != nil

	for attempt := 0; ; attempt++ {
		ctx, cancel := request.Context(), context.CancelFunc(func() {})
		if t.timeout > 0 {
			ctx, cancel = context.WithTimeout(ctx, t.timeout)
		}
		attemptRequest := request.WithContext(ctx)
		if attempt > 0 && request.GetBody != nil {
			body, err := request.GetBody()
			if err != nil {
				cancel()
				return nil, err
			}
			attemptRequest.Body = body
		}

		response, err := t.base.RoundTrip(attemptRequest)
		wait, retry := t.again(request, response, err, attempt, canReplay)
		if !retry {
			if err != nil {
				cancel()
				return nil, err
			}
			response.Body = &cancelOnClose{ReadCloser: response.Body, cancel: cancel}
			return response, nil
		}
		if response != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
			_ = response.Body.Close()
		}
		cancel()

		timer := time.NewTimer(wait)
		select {
		case <-request.Context().Done():
			timer.Stop()
			return nil, request.Context().Err()
		case <-timer.C:
		}
	}
}

// again says whether to send the request once more and how long to wait first. A read is retried after a 429, 502, 503 or 504 and
// after any failure to get an answer. A write is retried only where it is certain that nothing was done twice, or that the API said
// to wait and try again: after a 429, after a 503 that has a Retry-After and does not say the outcome is unknown or the key kept, and
// after a failure that happened before the request was sent (no connection, no DNS answer, no TLS handshake). A missed write is
// better than a duplicated one: a bare 502, a 503 without Retry-After, a 504 and a timeout waiting for the answer end the call.
func (t *retryTransport) again(request *http.Request, response *http.Response, err error, attempt int, canReplay bool) (time.Duration, bool) {
	if attempt >= t.maxRetries || !canReplay || request.Context().Err() != nil {
		return 0, false
	}
	write := isWrite(request.Method)
	if never, _ := request.Context().Value(neverRepeatKey{}).(bool); never && write {
		if err != nil && failedBeforeSending(err) {
			return t.backoff(attempt), true
		}
		if err == nil && response.StatusCode == http.StatusTooManyRequests {
			// The API's own rate limit answered: nothing reached the broker, so the same key is sent again after the wait.
			return max(t.backoff(attempt), min(parseRetryAfter(response.Header.Get("Retry-After"), time.Now()), maxRetryAfter)), true
		}
		return 0, false
	}
	if err != nil {
		if write && !failedBeforeSending(err) {
			return 0, false
		}
		return t.backoff(attempt), true
	}
	asked := parseRetryAfter(response.Header.Get("Retry-After"), time.Now())
	switch response.StatusCode {
	case http.StatusTooManyRequests:
	case http.StatusServiceUnavailable:
		if write && !safeToRepeat(response) {
			return 0, false
		}
	case http.StatusBadGateway, http.StatusGatewayTimeout:
		if write {
			return 0, false
		}
	default:
		return 0, false
	}
	wait := t.backoff(attempt)
	if asked > 0 {
		wait = max(wait, min(asked, maxRetryAfter))
	}
	return wait, true
}

// safeToRepeat is true for a 503 of a write that says to try again (Retry-After) and not that the change may have been made: the
// body is not outcome_unknown and the Idempotency-Key was not kept. The body is read and put back.
func safeToRepeat(response *http.Response) bool {
	if response.Header.Get("Retry-After") == "" || strings.EqualFold(response.Header.Get("Idempotency-Key-Kept"), "true") {
		return false
	}
	body, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	response.Body = io.NopCloser(bytes.NewReader(body))
	var problem struct {
		OutcomeUnknown bool `json:"outcome_unknown"`
	}
	return json.Unmarshal(body, &problem) != nil || !problem.OutcomeUnknown
}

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

// backoff is half of an exponential delay plus a random share of the other half, so that clients that failed together do not retry together.
func (t *retryTransport) backoff(attempt int) time.Duration {
	base := baseBackoff
	if t.delay > 0 {
		base = t.delay
	}
	delay := min(base<<min(attempt, 10), maxBackoff)
	half := delay / 2
	return half + mathrand.N(half+1)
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
