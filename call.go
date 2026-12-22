package traderspost

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// Ptr is a pointer to a copy of v: the way to set an optional parameter, as in &ListStrategiesParams{Owned: Ptr(true)}.
func Ptr[T any](v T) *T {
	return &v
}

// bodyOrEmpty is the body of an operation whose body is optional: the one given, else an empty one, which is sent as {}.
func bodyOrEmpty[T any](body *T) T {
	if body == nil {
		var empty T
		return empty
	}
	return *body
}

// ResponseInfo is what a successful (or failed) call knew of its answer besides the model: the status and the headers that matter.
// Ask for it with CaptureResponse.
type ResponseInfo struct {
	// StatusCode is the HTTP status of the last answer.
	StatusCode int
	// Header is the headers of the last answer.
	Header http.Header
	// RequestID is the X-Request-Id of the answer: quote it to TradersPost support.
	RequestID string
	// Replayed is true when the API answered the first result of an Idempotency-Key it already knew (Idempotent-Replayed: true).
	Replayed bool
	// RateLimitLimit, RateLimitRemaining and RateLimitReset are the RateLimit-* headers, -1 when the answer has none (Reset is in seconds).
	RateLimitLimit, RateLimitRemaining, RateLimitReset int
}

type responseInfoKey struct{}

// CaptureResponse returns a context that fills info with the answer of each call made with it (a list walk leaves the last page).
// It adds what a call answers without changing its result: the model stays the first result and the error an *Error.
//
//	var info traderspost.ResponseInfo
//	order, err := client.Orders.Create(traderspost.CaptureResponse(ctx, &info), accountID, input, nil)
//	if info.Replayed { ... }
func CaptureResponse(ctx context.Context, info *ResponseInfo) context.Context {
	return context.WithValue(ctx, responseInfoKey{}, info)
}

func recordResponse(ctx context.Context, response *http.Response) {
	if response == nil {
		return
	}
	info, capture := ctx.Value(responseInfoKey{}).(*ResponseInfo)
	call := callOf(ctx)
	if (!capture || info == nil) && (call == nil || call.onResponse == nil) {
		return
	}
	header := func(name string) int {
		if value, err := strconv.Atoi(response.Header.Get(name)); err == nil {
			return value
		}
		return -1
	}
	answer := ResponseInfo{
		StatusCode:         response.StatusCode,
		Header:             response.Header,
		RequestID:          response.Header.Get("X-Request-Id"),
		Replayed:           strings.EqualFold(response.Header.Get("Idempotent-Replayed"), "true"),
		RateLimitLimit:     header("RateLimit-Limit"),
		RateLimitRemaining: header("RateLimit-Remaining"),
		RateLimitReset:     header("RateLimit-Reset"),
	}
	if capture && info != nil {
		*info = answer
	}
	if call != nil && call.onResponse != nil {
		call.onResponse(answer)
	}
}

func withToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, genContextAccessToken, token)
}

// decodeAnswer reads the answer of a call that the generated code would have read as the wrong one of the two answers of a
// write that may be a dry run (the generated method answers the type of the first success, whatever the status), so it reads the
// body itself, from the response the generated method keeps.
func decodeAnswer(response *http.Response, err error, into any) error {
	if response == nil || response.StatusCode >= 300 {
		return convertError(response, err)
	}
	body, readErr := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if readErr != nil {
		// The status said it worked, and the body did not arrive: for a write the client cannot tell what it did with it.
		kind, message := ErrDecode, "the answer could not be read"
		if timedOut(readErr) {
			kind, message = ErrTimeout, "the answer timed out while it was read"
		}
		return &Error{kind: kind, StatusCode: response.StatusCode, Message: message, RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, IdempotencyKey: keyOf(response), cause: readErr, outcomeUnknown: keyOf(response) != ""}
	}
	if decodeErr := json.Unmarshal(body, into); decodeErr != nil {
		return &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: "the answer is not what the API documents", RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, IdempotencyKey: keyOf(response), cause: decodeErr, outcomeUnknown: keyOf(response) != ""}
	}
	return nil
}

// unexpectedAnswer is the error of an answer that is the other one of the two of a write that may be a dry run.
func unexpectedAnswer(response *http.Response, message string) error {
	return &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: message, RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, IdempotencyKey: keyOf(response), outcomeUnknown: keyOf(response) != ""}
}

type neverRepeatKey struct{}

// neverRepeat marks the context of a write the API never repeats (creating, modifying and cancelling orders, closing positions: any
// failure keeps its Idempotency-Key and a repeat with it is refused), so Error.Retryable advises repeating it only after a 429 (the
// API's own rate limit, nothing reached the broker) or a failure that happened before the request was sent. The client still sends a
// key, which makes a replay of a success answer the first result.
func neverRepeat(ctx context.Context) context.Context {
	return context.WithValue(ctx, neverRepeatKey{}, true)
}

// keyOf is the Idempotency-Key a response was sent with: only a write that changes something has one, so an answer to such a call that
// cannot be read leaves its outcome unknown.
func keyOf(response *http.Response) string {
	if response.Request == nil {
		return ""
	}
	return response.Request.Header.Get("Idempotency-Key")
}
