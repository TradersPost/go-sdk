package traderspost

import (
	"bytes"
	"compress/gzip"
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
)

// jsonUnmarshalProblem reads a problem so that a member a later version of the API adds to an entry of `errors` loses nothing. The
// generated union of the two kinds of entry refuses a member it does not know, so such an entry is read by the key that names its kind.
func jsonUnmarshalProblem(body []byte, problem *Problem) error {
	type plain Problem
	read := struct {
		*plain
		Errors []json.RawMessage `json:"errors"`
	}{plain: (*plain)(problem)}
	if err := json.Unmarshal(body, &read); err != nil {
		return err
	}
	for _, raw := range read.Errors {
		var entry ProblemError
		if json.Unmarshal(raw, &entry) != nil {
			var members map[string]json.RawMessage
			if err := json.Unmarshal(raw, &members); err != nil {
				return err
			}
			var err error
			if _, isField := members["field"]; isField {
				err = json.Unmarshal(raw, &entry.FieldError)
			} else {
				err = json.Unmarshal(raw, &entry.SignalError)
			}
			if err != nil {
				return err
			}
		}
		problem.Errors = append(problem.Errors, entry)
	}
	return nil
}

// transport is the http.RoundTripper the client sends everything through. It never repeats a request itself (the HTTP/2 of net/http
// may send one again, with its key, when the server says it did not take it: GOAWAY or REFUSED_STREAM): it gives every write an
// Idempotency-Key (a random UUID, unless the request has one already), limits each request to the timeout (the answer and its body
// together), and marks a failure to get an answer so that the Error can say whether repeating is safe and which key was sent. What
// to do after a failure is the caller's decision.
type transport struct {
	base http.RoundTripper
	// foreign says that base is code of the caller, whose error text is never printed.
	foreign bool
	timeout time.Duration
	// ceiling is the Timeout of the caller's http.Client: no request takes longer. Zero is none.
	ceiling time.Duration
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
	// A list that came out empty is a mistake of the caller, which the API would refuse with a 422: it is refused before it is sent.
	for name, values := range request.URL.Query() {
		if (name == "symbols" || name == "asset_classes") && strings.Trim(strings.Join(values, ""), ", \t\r\n") == "" {
			return nil, &Error{kind: ErrInvalidArgument, Message: name + " names nothing: name at least one, or leave an optional filter out to mean all"}
		}
	}
	if call := callOf(request.Context()); call != nil {
		if err := checkHeaders(call.headers); err != nil {
			return nil, err
		}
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
			// A deadline that has passed makes time.Until negative, which would otherwise take the limit off.
			if call.timeout < 0 {
				return nil, &Error{kind: ErrInvalidArgument, Message: fmt.Sprintf("WithTimeout(%s): the timeout cannot be negative", call.timeout)}
			}
			timeout = call.timeout
		}
		if strings.TrimSpace(call.idempotencyKey) != "" {
			if keyed {
				request.Header.Set("Idempotency-Key", call.idempotencyKey)
			} else {
				return nil, errKeyNotAllowed(request)
			}
		}
	}
	// An empty key is no key: a write gets a random one below, and nothing else sends the header at all.
	if strings.TrimSpace(request.Header.Get("Idempotency-Key")) == "" {
		request.Header.Del("Idempotency-Key")
	}
	if !keyed && request.Header.Get("Idempotency-Key") != "" {
		return nil, errKeyNotAllowed(request)
	}
	if keyed && request.Header.Get("Idempotency-Key") == "" {
		request.Header.Set("Idempotency-Key", newIdempotencyKey())
	}
	// net/http refuses a line break only once the call is under way, which reads as a write that may have been applied, and sends
	// bytes that are not ASCII as they are.
	if !sendable(request.Header.Get("Idempotency-Key")) {
		return nil, &Error{kind: ErrInvalidArgument, Message: "the Idempotency-Key must be printable ASCII text"}
	}

	if t.ceiling > 0 && (timeout <= 0 || t.ceiling < timeout) {
		timeout = t.ceiling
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
		token, err := t.provider(outsideTheCall(ctx))
		if token = strings.TrimSpace(token); err != nil || token == "" || !sendable(token) {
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
	// A context that has ended already: net/http answers without asking for a connection, which reads as a write that may have been
	// applied, though nothing was sent.
	if err := ctx.Err(); err != nil {
		cancel()
		if request.Body != nil {
			_ = request.Body.Close()
		}
		outcome := outcomeOf(request, nil, err)
		outcome.opening = true
		return nil, &unanswered{error: err, repeatable: outcome.repeatable(), unknown: outcome.outcomeUnknown(), key: request.Header.Get("Idempotency-Key")}
	}
	// Whether a connection was asked for, and whether one was ever got (the TLS handshake included): without one nothing was written.
	// And whether the request was ever written: a RoundTripper of the caller that retries may fail to connect after an attempt that was.
	var asked, connected, written atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn:      func(string) { asked.Store(true) },
		GotConn:      func(httptrace.GotConnInfo) { connected.Store(true) },
		WroteHeaders: func() { written.Store(true) },
	})

	response, err := t.base.RoundTrip(onceOnly(request.WithContext(ctx)))
	if err == nil && response == nil {
		err = errors.New("the HTTP transport answered with no response and no error")
	}
	if err != nil {
		cancel()
		outcome := outcomeOf(request, nil, err)
		outcome.connected = connected.Load()
		// A deadline or a cancellation while the connection opens says nothing of the dial or of TLS. A RoundTripper that does not
		// trace asks for none, and nothing is assumed of it.
		outcome.opening = asked.Load() && !outcome.connected
		outcome.written = written.Load()
		return nil, &unanswered{error: err, repeatable: outcome.repeatable(), unknown: outcome.outcomeUnknown(), key: request.Header.Get("Idempotency-Key"), foreign: t.foreign}
	}
	if response.Body == nil { // a RoundTripper of the caller may leave it out
		response.Body = http.NoBody
	}
	decodeGzip(response)
	// The request as it was sent, with its key: the Error reads it.
	response.Request = request.WithContext(ctx)
	if t.foreign {
		response.Body = &foreignBody{response.Body}
	}
	response.Body = &cancelOnClose{ReadCloser: response.Body, cancel: cancel}
	if strings.HasSuffix(request.URL.Path, "/v1/streaming/sessions") {
		response.Body = &cappedBody{ReadCloser: response.Body, left: sessionBodyLimit}
	}
	return response, nil
}

// sessionBodyLimit is the most bytes an answer of the streaming session call may have: a session is small, so a larger answer is not
// one, and it would be held in memory whole.
const sessionBodyLimit = 1 << 20

var errSessionTooLarge = fmt.Errorf("the answer is larger than %d bytes", sessionBodyLimit)

// cappedBody cuts off a body after left bytes: reading past them fails, so no whole answer came.
type cappedBody struct {
	io.ReadCloser
	left int
}

func (b *cappedBody) Read(p []byte) (int, error) {
	// One byte more than is left shows whether the body goes on.
	if len(p) > b.left+1 {
		p = p[:b.left+1]
	}
	n, err := b.ReadCloser.Read(p)
	if n > b.left {
		n, b.left = b.left, 0
		return n, errSessionTooLarge
	}
	b.left -= n
	return n, err
}

// checkHeaders refuses a header of a call that cannot go on the wire as it is: net/http refuses a bad one only once the call is under
// way, which reads as a write that may have been applied, and sends bytes that are not ASCII as they are. No value is repeated.
func checkHeaders(headers http.Header) error {
	for name, values := range headers {
		if !headerName(name) {
			return &Error{kind: ErrInvalidArgument, Message: fmt.Sprintf("WithHeaders: %q is not a header name", name)}
		}
		for _, value := range values {
			if !sendable(strings.ReplaceAll(value, "\t", " ")) {
				return &Error{kind: ErrInvalidArgument, Message: "WithHeaders: the value of " + name + " must be printable ASCII text"}
			}
		}
	}
	return nil
}

// headerName is true for a token of RFC 9110.
func headerName(name string) bool {
	return name != "" && !strings.ContainsFunc(name, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", r))
	})
}

// decodeGzip reads an answer that names gzip in Content-Encoding and that net/http left as it came: it decodes only the exact value
// "gzip", not "identity, gzip".
func decodeGzip(response *http.Response) {
	zipped := false
	for _, value := range response.Header.Values("Content-Encoding") {
		for _, encoding := range strings.Split(value, ",") {
			switch strings.ToLower(strings.TrimSpace(encoding)) {
			case "gzip":
				if zipped {
					return // twice over is not ours to unpick
				}
				zipped = true
			case "identity", "":
			default:
				return
			}
		}
	}
	if !zipped || response.Uncompressed {
		return
	}
	response.Body = &gzipBody{source: response.Body}
	response.Header.Del("Content-Encoding")
	response.Header.Del("Content-Length")
	response.ContentLength, response.Uncompressed = -1, true
}

// gzipBody opens the gzip stream at the first read, so that an answer with no body is no error.
type gzipBody struct {
	source io.ReadCloser
	zipped *gzip.Reader
	err    error
}

func (b *gzipBody) Read(p []byte) (int, error) {
	if b.zipped == nil && b.err == nil {
		b.zipped, b.err = gzip.NewReader(b.source)
	}
	if b.err != nil {
		return 0, b.err
	}
	return b.zipped.Read(p)
}

func (b *gzipBody) Close() error { return b.source.Close() }

// onceOnly is the request as it goes to the base transport. net/http takes a request with an Idempotency-Key or X-Idempotency-Key header
// for one it may send again by itself when a reused connection dies before the answer, and a write is not to be repeated. It looks
// them up by their canonical names only, so they go under the lower case ones, which are the same headers on the wire.
func onceOnly(request *http.Request) *http.Request {
	sent := request
	for _, name := range []string{"Idempotency-Key", "X-Idempotency-Key"} {
		values, found := request.Header[name]
		if !found {
			continue
		}
		if sent == request {
			sent = request.Clone(request.Context())
		}
		delete(sent.Header, name)
		sent.Header[strings.ToLower(name)] = values
	}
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
	// opening says, of the same, that the connection was still opening.
	opening bool
	// written says, of the same, that the request was written to a connection, whatever failed afterwards.
	written bool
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
		return !a.write || a.nothingSent()
	}
	switch a.status {
	case http.StatusTooManyRequests:
		return true
	case http.StatusServiceUnavailable:
		return !a.write || (!a.broker && a.header.Get("Retry-After") != "" && !keyKept(a.header) && !a.unknown())
	case http.StatusBadGateway, http.StatusGatewayTimeout:
		return !a.write
	}
	return false
}

// nothingSent is true of a failure without an answer that happened before the request was written.
func (a tryOutcome) nothingSent() bool {
	return !a.written && (a.opening || failedBeforeSending(a.err, a.connected))
}

// keyKept is true when the API held on to the Idempotency-Key of a write: it does not say whether the write was applied.
func keyKept(header http.Header) bool {
	return strings.EqualFold(header.Get("Idempotency-Key-Kept"), "true")
}

// mayBeKeyInProgress is true for the 409 of a key in progress or kept, which does not say whether the first call was applied, and for a
// 409 without a readable code, which may be that one: every documented 409 has a code.
func mayBeKeyInProgress(status int, body []byte) bool {
	var problem struct {
		Code string `json:"code"`
	}
	return status == http.StatusConflict && (json.Unmarshal(body, &problem) != nil || problem.Code == "" || problem.Code == "idempotency_in_progress")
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
	foreign    bool
}

func (e *unanswered) Unwrap() error { return e.error }

// callersCode says whether the transport of the caller's client is their own code (a wrapper included), rather than the standard
// library's: what such code raises may hold anything it saw, a token included.
func callersCode(client *http.Client) bool {
	if client == nil || client.Transport == nil {
		return false
	}
	_, standard := client.Transport.(*http.Transport)
	return !standard
}

// foreignError marks what the caller's code raised while the answer was read.
type foreignError struct{ error }

func (e *foreignError) Unwrap() error { return e.error }

type foreignBody struct{ io.ReadCloser }

func (b *foreignBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		err = &foreignError{err}
	}
	return n, err
}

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
		return !a.nothingSent()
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
