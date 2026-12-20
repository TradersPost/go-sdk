package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Kind is the kind of an Error. It is an error itself, so that errors.Is(err, traderspost.ErrNotFound) tells the kind of any error
// of a call, and its value is stable.
type Kind string

// The kinds of Error. A status that none of them names (400, 405, ...) is ErrRequest.
const (
	// ErrAuthentication is a 401: the token is missing, wrong, expired or revoked.
	ErrAuthentication Kind = "authentication"
	// ErrPermission is a 403 (the token lacks a scope) or a 402 (the plan does not include the API).
	ErrPermission Kind = "permission"
	// ErrNotFound is a 404.
	ErrNotFound Kind = "not_found"
	// ErrConflict is a 409.
	ErrConflict Kind = "conflict"
	// ErrValidation is a 422, or a call the client refused before sending it. Error.Problem.Errors says which fields.
	ErrValidation Kind = "validation"
	// ErrRateLimit is a 429. Error.RetryAfter says when to try again.
	ErrRateLimit Kind = "rate_limit"
	// ErrServer is a 5xx.
	ErrServer Kind = "server"
	// ErrConnection is a call that got no answer: the network failed, the attempt timed out or the context ended. Error.Unwrap is the cause.
	ErrConnection Kind = "connection"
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
	// Header is the headers of the answer, nil when there was no answer.
	Header http.Header

	kind  Kind
	cause error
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
	if e.cause != nil && e.StatusCode == 0 {
		b.WriteString(": ")
		b.WriteString(e.cause.Error())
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
// (404 is ErrNotFound, 422 ErrValidation, 0 ErrConnection), so errors.Is, IsNotFound and Retryable behave as for a real answer.
// Set RequestID, RetryAfter or Problem on the result when the code under test reads them.
//
//	return nil, traderspost.NewError(http.StatusNotFound, "not_found", "No strategy with that id exists on this account.")
func NewError(statusCode int, code, message string) *Error {
	return &Error{StatusCode: statusCode, Code: code, Message: message}
}

// Retryable is true for what is worth trying again later: a rate limit, a 502, 503 or 504, and a call that got no answer. The
// client has already retried them as often as WithMaxRetries says.
func (e *Error) Retryable() bool {
	switch {
	case errors.Is(e.cause, context.Canceled):
		return false
	case e.Kind() == ErrConnection, e.Kind() == ErrRateLimit:
		return true
	default:
		return e.StatusCode == http.StatusBadGateway || e.StatusCode == http.StatusServiceUnavailable || e.StatusCode == http.StatusGatewayTimeout
	}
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

// IsPermission is true when err is a 403 or a 402.
func IsPermission(err error) bool { return errors.Is(err, ErrPermission) }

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

// IsConnection is true when the call got no answer.
func IsConnection(err error) bool { return errors.Is(err, ErrConnection) }

// IsRetryable is true when err is an Error worth trying again later (see Error.Retryable).
func IsRetryable(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Retryable()
}

func kindOfStatus(status int) Kind {
	switch {
	case status == http.StatusUnauthorized:
		return ErrAuthentication
	case status == http.StatusPaymentRequired, status == http.StatusForbidden:
		return ErrPermission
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
	if seconds, err := strconv.ParseFloat(value, 64); err == nil {
		if seconds < 0 {
			return 0
		}
		return time.Duration(seconds * float64(time.Second))
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		return at.Sub(now)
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

// convertError turns what the generated code answers into an *Error: a failure status, or a call without an answer.
func convertError(response *http.Response, err error) error {
	if err == nil {
		return nil
	}
	var existing *Error
	if errors.As(err, &existing) {
		return err
	}
	var generated *GenericOpenAPIError
	if errors.As(err, &generated) && response != nil && response.StatusCode >= 300 {
		return newAPIError(response, generated.Body())
	}
	if response != nil {
		return &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: "the answer is not what the API documents", RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, cause: err}
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return &Error{kind: ErrConnection, Message: "the request got no answer", cause: err}
	}
	// What is left was refused by the generated code before sending (a required parameter missing, a value too long).
	return &Error{kind: ErrValidation, Message: err.Error()}
}
