package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Kind is the kind of an Error. It is an error itself, so that errors.Is(err, traderspost.ErrNotFound) tells the kind of any error
// of a call, and its value is stable.
type Kind string

// The kinds of Error. A status that none of them names (405, 410, 413, ...) is ErrRequest, never lost.
const (
	// ErrAuthentication is a 401: the token is missing, wrong, expired or revoked.
	ErrAuthentication Kind = "authentication"
	// ErrPaymentRequired is a 402: the plan does not include the API (or the operation).
	ErrPaymentRequired Kind = "payment_required"
	// ErrPermission is a 403: the token lacks a scope. Error.RequiredScopes says which.
	ErrPermission Kind = "permission"
	// ErrNotFound is a 404.
	ErrNotFound Kind = "not_found"
	// ErrConflict is a 409.
	ErrConflict Kind = "conflict"
	// ErrBadRequest is a 400: the request is not one the API can read.
	ErrBadRequest Kind = "bad_request"
	// ErrValidation is a 422: Error.FieldErrors says which fields are refused.
	ErrValidation Kind = "validation"
	// ErrRateLimit is a 429. Error.RetryAfter says when to try again.
	ErrRateLimit Kind = "rate_limit"
	// ErrServer is a 5xx.
	ErrServer Kind = "server"
	// ErrConnection is a call that got no answer: the network failed (refused, reset, DNS, TLS), the answer was cut off before its body was whole, or the context was cancelled. Error.Unwrap is the cause.
	ErrConnection Kind = "connection"
	// ErrTimeout is a call whose deadline passed, before the headers or while the body was read: the timeout of the call or of the client, or
	// the deadline of the context. Error.Unwrap is the cause (context.DeadlineExceeded).
	ErrTimeout Kind = "timeout"
	// ErrConfiguration is a client that cannot be made: no token, a base URL or a certificate that does not work. It is not an answer of the API.
	ErrConfiguration Kind = "configuration"
	// ErrInvalidArgument is a call the client refused before sending it (a required parameter missing, a value too long). It is not an answer of the API.
	ErrInvalidArgument Kind = "invalid_argument"
	// ErrDecode is an answer the client could not read as what the API documents.
	ErrDecode Kind = "decode"
	// ErrRequest is any other refusal of the API (400, 405, ...).
	ErrRequest Kind = "request"
)

// Error implements error.
func (k Kind) Error() string {
	return "traderspost: " + string(k) + " error"
}

// Error is what every call of the client answers when it fails: use errors.As to get it.
//
//	var apiErr *traderspost.Error
//	if errors.As(err, &apiErr) {
//		fmt.Println(apiErr.StatusCode, apiErr.Code, apiErr.RequestID)
//	}
//
// Test the kind with errors.Is(err, traderspost.ErrNotFound) or IsNotFound(err).
type Error struct {
	// StatusCode is the HTTP status, 0 when there was no answer.
	StatusCode int
	// Code is the stable name of the problem the API answered (not_found, validation_failed, rate_limited, ...): branch on it, not on Message.
	Code string
	// Message is what happened, in a sentence for a person: the detail of the problem, else its title.
	Message string
	// Problem is the application/problem+json body the API answered, nil when it answered another body or none.
	Problem *Problem
	// RequestID is the id of the request: quote it to TradersPost support.
	RequestID string
	// RetryAfter is how long the API asked to wait before trying again, 0 when it did not ask.
	RetryAfter time.Duration
	// Header is all the headers of the answer, nil when there was no answer.
	Header http.Header
	// Body is the raw body of the answer, nil when there was no answer or it had none. It is also nil for a success answer of an operation
	// whose answer holds a secret (a webhook address, a stream ticket): no error keeps it.
	Body []byte
	// IdempotencyKey is the Idempotency-Key the call was sent with, empty for a read. Send it again (IdempotencyKey in the params of
	// the call) to repeat a write whose outcome is unknown without doing it twice.
	IdempotencyKey string

	kind  Kind
	cause error
	// retryable is the advice of Retryable; set when the error is built.
	retryable bool
	// outcomeUnknown is the answer of OutcomeUnknown; set when the error is built.
	outcomeUnknown bool
	// noToken marks a call the TokenProvider failed: a stream tries it again when it reconnects.
	noToken bool
	// unprinted: the cause came from code of the caller, so Error names its type and does not repeat its text.
	unprinted bool
}

// Error is the status, the code, the detail and the request id. It never holds a header or the body of the request.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("traderspost: ")
	if e.StatusCode != 0 {
		b.WriteString(strconv.Itoa(e.StatusCode))
		b.WriteString(" ")
	}
	if e.Code != "" {
		b.WriteString(e.Code)
		b.WriteString(": ")
	}
	if e.Message != "" {
		b.WriteString(e.Message)
	} else {
		b.WriteString(string(e.Kind()))
	}
	// A cause that is the message itself (ErrMissingToken) is not said twice.
	if e.cause != nil && e.StatusCode == 0 && strings.TrimPrefix(e.cause.Error(), "traderspost: ") != e.Message {
		b.WriteString(": ")
		if e.unprinted {
			b.WriteString(classOf(e.cause))
		} else {
			b.WriteString(e.cause.Error())
		}
	}
	if e.RequestID != "" {
		b.WriteString(" (request ")
		b.WriteString(e.RequestID)
		b.WriteString(")")
	}
	return b.String()
}

// Unwrap is the cause of an error without an answer (the network error, context.Canceled, context.DeadlineExceeded).
func (e *Error) Unwrap() error {
	return e.cause
}

// Is makes errors.Is(err, ErrNotFound) and the other kinds work.
func (e *Error) Is(target error) bool {
	kind, ok := target.(Kind)
	return ok && kind == e.Kind()
}

// Kind is the kind of the error. An *Error built by hand (in a test, with NewError or as a literal) has the kind its StatusCode
// names: 404 is ErrNotFound, 0 is ErrConnection.
func (e *Error) Kind() Kind {
	if e.kind != "" {
		return e.kind
	}
	if e.StatusCode == 0 {
		return ErrConnection
	}
	return kindOfStatus(e.StatusCode)
}

// NewError is an *Error as the client makes it, for a test that stands in for a group of the client: its kind follows from the status
// (404 is ErrNotFound, 422 ErrValidation, 0 ErrConnection), so errors.Is and IsNotFound behave as for a real answer (Retryable is true for a 429 only).
// Set RequestID, RetryAfter or Problem on the result when the code under test reads them.
//
//	return nil, traderspost.NewError(http.StatusNotFound, "not_found", "No strategy with that id exists on this account.")
func NewError(statusCode int, code, message string) *Error {
	return &Error{StatusCode: statusCode, Code: code, Message: message, retryable: statusCode == http.StatusTooManyRequests}
}

// Retryable is advice only: the client never retries a call, the caller decides. It is true only where sending the same call again is
// safe. For a read: after a 429, 502, 503 or 504, and a call that got no answer (a timeout included). For a write: after a 429,
// after a 503 with a Retry-After that does not say outcome_unknown and is not Idempotency-Key-Kept: true, and after a connection that
// failed before the request was sent; for an order or a position write (create, modify, cancel, close) after a 429 or a failure
// before the request was sent only, never after a 503. It is false for a write after a bare 502, 503 or 504, a timeout, a reset or a
// stalled body: its outcome is unknown, and it may have been applied. It is false for every other 4xx and for a cancelled context.
//
// Calling a write again is a new call with a new Idempotency-Key, which does not protect against a duplicate. To repeat a write whose
// outcome is unknown, send the same request with the same key: Error.IdempotencyKey is the key that was sent (or set your own
// IdempotencyKey in the params of the first call). The API then answers the first result or refuses, and never does it twice.
//
// An *Error built by NewError is retryable for a 429 only.
func (e *Error) Retryable() bool {
	return e.retryable && !errors.Is(e.cause, context.Canceled)
}

// OutcomeUnknown is true when the call is a write that may have been applied and the client has no definitive answer or the status says
// so: a timeout or a lost connection after the request was sent, a stalled body, a success answer that cannot be read (an HTML page, cut off
// JSON), a bare 502, 503 or 504 (a 503 without Retry-After, or with outcome_unknown or Idempotency-Key-Kept: true), a 408. For an order or position write (create, modify, cancel, close) it is true after
// any 5xx and a 408, whatever Retry-After or the body say. It is never true for a read, for a failure before the request was sent, for a
// preview (dry run) or together with Retryable, and by the status alone for no 4xx but 408 and a 409 that is or may be
// idempotency_in_progress. Whatever the status, it is true when the answer to a write says outcome_unknown: true.
// A write answered with Idempotency-Key-Kept: true is unknown on any status, and so is one answered 409 idempotency_in_progress (its key is in progress or kept),
// or a 409 whose code cannot be read: that answer does not say whether the first call was applied.
//
// When OutcomeUnknown is true the call may have been applied: read the state, or repeat it with the same idempotency key (Error.IdempotencyKey);
// never repeat it with a new key.
func (e *Error) OutcomeUnknown() bool {
	return e.outcomeUnknown
}

// RequiredScopes are the scopes a 403 says the token lacks; empty for any other error.
func (e *Error) RequiredScopes() []string {
	if e.Problem == nil {
		return nil
	}
	scopes := make([]string, 0, len(e.Problem.RequiredScopes))
	for _, scope := range e.Problem.RequiredScopes {
		scopes = append(scopes, string(scope))
	}
	return scopes
}

// FieldErrors are the fields a 422 validation_failed says are not valid (the field as the request wrote it, and what is wrong with
// it); empty for any other error. Problem.Errors has the entries as the API sent them, which is another list on an invalid_payload.
func (e *Error) FieldErrors() []FieldError {
	if e.Problem == nil {
		return nil
	}
	var fields []FieldError
	for _, entry := range e.Problem.Errors {
		if entry.FieldError != nil {
			fields = append(fields, *entry.FieldError)
		}
	}
	return fields
}

// IsAuthentication is true when err is a 401.
func IsAuthentication(err error) bool { return errors.Is(err, ErrAuthentication) }

// IsPermission is true when err is a 403.
func IsPermission(err error) bool { return errors.Is(err, ErrPermission) }

// IsPaymentRequired is true when err is a 402.
func IsPaymentRequired(err error) bool { return errors.Is(err, ErrPaymentRequired) }

// IsBadRequest is true when err is a 400.
func IsBadRequest(err error) bool { return errors.Is(err, ErrBadRequest) }

// IsNotFound is true when err is a 404.
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// IsConflict is true when err is a 409.
func IsConflict(err error) bool { return errors.Is(err, ErrConflict) }

// IsValidation is true when err is a 422.
func IsValidation(err error) bool { return errors.Is(err, ErrValidation) }

// IsRateLimit is true when err is a 429.
func IsRateLimit(err error) bool { return errors.Is(err, ErrRateLimit) }

// IsServer is true when err is a 5xx.
func IsServer(err error) bool { return errors.Is(err, ErrServer) }

// IsConnection is true when the call got no answer (a timeout is IsTimeout).
func IsConnection(err error) bool { return errors.Is(err, ErrConnection) }

// IsTimeout is true when the deadline of the call passed.
func IsTimeout(err error) bool { return errors.Is(err, ErrTimeout) }

// IsOutcomeUnknown is true when err is an Error of a write that may have been applied (see Error.OutcomeUnknown).
func IsOutcomeUnknown(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.OutcomeUnknown()
}

// IsRetryable is true when err is an Error worth trying again later (see Error.Retryable).
func IsRetryable(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Retryable()
}

func kindOfStatus(status int) Kind {
	switch {
	case status == http.StatusUnauthorized:
		return ErrAuthentication
	case status == http.StatusPaymentRequired:
		return ErrPaymentRequired
	case status == http.StatusForbidden:
		return ErrPermission
	case status == http.StatusBadRequest:
		return ErrBadRequest
	case status == http.StatusNotFound:
		return ErrNotFound
	case status == http.StatusConflict:
		return ErrConflict
	case status == http.StatusUnprocessableEntity:
		return ErrValidation
	case status == http.StatusTooManyRequests:
		return ErrRateLimit
	case status >= 500:
		return ErrServer
	default:
		return ErrRequest
	}
}

// parseRetryAfter reads Retry-After: a number of seconds or an HTTP date. 0 when it is absent or unreadable.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		wait, _ := clampSeconds(seconds)
		return wait
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		wait, _ := clampSeconds(at.Sub(now).Seconds())
		return wait
	}
	return 0
}

// newAPIError is the Error of a response with a failure status.
func newAPIError(response *http.Response, body []byte) *Error {
	e := &Error{
		StatusCode: response.StatusCode,
		Header:     response.Header,
		RequestID:  response.Header.Get("X-Request-Id"),
		RetryAfter: parseRetryAfter(response.Header.Get("Retry-After"), time.Now()),
		kind:       kindOfStatus(response.StatusCode),
	}
	e.Body = body
	// A response that does not know its request is treated as the answer to a write, which repeats the least.
	answered := tryOutcome{write: true, status: response.StatusCode, header: response.Header}
	if request := response.Request; request != nil {
		answered = outcomeOf(request, response, nil)
		e.IdempotencyKey = request.Header.Get("Idempotency-Key")
	}
	answered.unknown = func() bool { return bodySaysOutcomeUnknown(body) }
	e.retryable = answered.repeatable()
	e.outcomeUnknown = answered.outcomeUnknown()
	// The server knows best: what its body calls unknown is unknown, whatever the status says, and then repeating is not advised.
	if answered.write && !answered.preview && (bodySaysOutcomeUnknown(body) || mayBeKeyInProgress(response.StatusCode, body) || keyKept(response.Header)) {
		e.outcomeUnknown, e.retryable = true, false
	}
	// A compressed body that cannot be read may have said that the outcome is unknown.
	if answered.write && !answered.preview && response.StatusCode >= 500 && encodedUnread(response.Header, body) {
		e.outcomeUnknown, e.retryable = true, false
	}

	// What the answer says is read leniently, so that a body that is not exactly the documented problem still gives its code and detail.
	var lenient struct {
		Code      string `json:"code"`
		Title     string `json:"title"`
		Detail    string `json:"detail"`
		RequestID string `json:"request_id"`
	}
	if err := json.Unmarshal(body, &lenient); err == nil {
		e.Code = lenient.Code
		e.Message = lenient.Detail
		if e.Message == "" {
			e.Message = lenient.Title
		}
		if e.RequestID == "" {
			e.RequestID = lenient.RequestID
		}
	}
	var problem Problem
	if err := jsonUnmarshalProblem(body, &problem); err == nil {
		e.Problem = &problem
	}
	if e.Message == "" {
		e.Message = strings.ToLower(http.StatusText(response.StatusCode))
		if e.Message == "" {
			e.Message = "the API answered " + strconv.Itoa(response.StatusCode)
		}
	}
	return e
}

// encodedUnread is true for a body still under an encoding that was not undone (decodeGzip and net/http take the header of the one
// they undo away) and that does not read as JSON.
func encodedUnread(header http.Header, body []byte) bool {
	for _, value := range header.Values("Content-Encoding") {
		for _, encoding := range strings.Split(value, ",") {
			if encoding = strings.TrimSpace(encoding); encoding != "" && !strings.EqualFold(encoding, "identity") {
				return !json.Valid(body)
			}
		}
	}
	return false
}

// convertError turns what the generated code answers into an *Error: a failure status, or a call without an answer.
func convertError(response *http.Response, err error) error {
	if err == nil {
		return nil
	}
	// What client.Do answers holds the error of the transport directly. A write that got no answer is of unknown outcome whatever the
	// caller's code raised, an *Error included.
	var sent *url.Error
	var direct *unanswered
	if errors.As(err, &sent) {
		direct, _ = sent.Err.(*unanswered)
	}
	var existing *Error
	if (direct == nil || direct.key == "") && errors.As(err, &existing) {
		return existing
	}
	if cutOff(response, err) {
		return newCutOffError(response, err)
	}
	var generated *genGenericOpenAPIError
	if errors.As(err, &generated) && response != nil && response.StatusCode >= 300 {
		return newAPIError(response, generated.Body())
	}
	if response != nil {
		return decodeError(response, "the answer is not what the API documents", err)
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		var marked *unanswered
		kind, message := ErrConnection, "the request got no answer"
		if timedOut(err) {
			kind, message = ErrTimeout, "the request timed out"
		}
		return &Error{kind: kind, Message: message, cause: err, retryable: errors.As(err, &marked) && marked.repeatable, outcomeUnknown: errors.As(err, &marked) && marked.unknown, IdempotencyKey: sentKey(err), unprinted: marked != nil && marked.foreign}
	}
	// What is left was refused by the generated code before sending (a required parameter missing, a value too long).
	return &Error{kind: ErrInvalidArgument, Message: err.Error()}
}

// cutOff is true when the status line arrived and the body did not: the generated code answers the error of the read itself, and
// wraps everything it says about a body it did read.
func cutOff(response *http.Response, err error) bool {
	var generated *genGenericOpenAPIError
	return response != nil && err != nil && !errors.As(err, &generated)
}

// newCutOffError is the Error of such an answer. A body cut by the timeout or a broken connection is no answer, whatever status it began
// with: a read is safe to repeat, and the outcome of a write is unknown.
func newCutOffError(response *http.Response, err error) *Error {
	kind, message := ErrConnection, "the answer was cut off"
	if timedOut(err) {
		kind, message = ErrTimeout, "the answer timed out while it was read"
	}
	answered := tryOutcome{write: true, err: err, connected: true}
	if response.Request != nil {
		answered = outcomeOf(response.Request, nil, err)
		answered.connected = true
	}
	return &Error{
		kind: kind, Message: message, cause: err,
		unprinted: errors.As(err, new(*foreignError)),
		RequestID: response.Header.Get("X-Request-Id"), IdempotencyKey: keyOf(response),
		RetryAfter: parseRetryAfter(response.Header.Get("Retry-After"), time.Now()),
		retryable:  answered.repeatable(), outcomeUnknown: answered.outcomeUnknown(),
	}
}

// classOf describes what the caller's HTTP client raised without its text: its type, and the context error or errno under it.
func classOf(cause error) string {
	var marked *unanswered
	var read *foreignError
	var sent *url.Error
	switch {
	case errors.As(cause, &marked):
		cause = marked.error
	case errors.As(cause, &read):
		cause = read.error
	case errors.As(cause, &sent):
		cause = sent.Err
	}
	text := fmt.Sprintf("the HTTP client raised %T", cause)
	for _, known := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(cause, known) {
			text += " (" + known.Error() + ")"
		}
	}
	var errno syscall.Errno
	if errors.As(cause, &errno) {
		text += " (" + errno.Error() + ")"
	}
	return text
}

// sentKey is the Idempotency-Key the transport sent before a failure to get an answer.
func sentKey(err error) string {
	var marked *unanswered
	if errors.As(err, &marked) {
		return marked.key
	}
	return ""
}

// timedOut is true for a deadline that passed: the context's, or a timeout of the network.
func timedOut(err error) bool {
	var network net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout())
}
