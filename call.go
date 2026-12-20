package traderspost

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	api "github.com/TradersPost/traderspost-go/internal/api"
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
	info, ok := ctx.Value(responseInfoKey{}).(*ResponseInfo)
	if !ok || info == nil || response == nil {
		return
	}
	header := func(name string) int {
		if value, err := strconv.Atoi(response.Header.Get(name)); err == nil {
			return value
		}
		return -1
	}
	*info = ResponseInfo{
		StatusCode:         response.StatusCode,
		Header:             response.Header,
		RequestID:          response.Header.Get("X-Request-Id"),
		Replayed:           strings.EqualFold(response.Header.Get("Idempotent-Replayed"), "true"),
		RateLimitLimit:     header("RateLimit-Limit"),
		RateLimitRemaining: header("RateLimit-Remaining"),
		RateLimitReset:     header("RateLimit-Reset"),
	}
}

func withToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, api.ContextAccessToken, token)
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
		return &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: "the answer could not be read", RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, cause: readErr}
	}
	if decodeErr := json.Unmarshal(body, into); decodeErr != nil {
		return &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: "the answer is not what the API documents", RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, cause: decodeErr}
	}
	return nil
}

// unexpectedAnswer is the error of an answer that is the other one of the two of a write that may be a dry run.
func unexpectedAnswer(response *http.Response, message string) error {
	return &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: message, RequestID: response.Header.Get("X-Request-Id"), Header: response.Header}
}

type neverRepeatKey struct{}

// neverRepeat marks the context of a write the API never repeats (creating, modifying and cancelling orders, closing positions: any
// failure keeps its Idempotency-Key and a repeat with it is refused), so the client repeats it only after a 429 (the API's own rate limit, nothing reached the broker) or a failure that happened
// before the request was sent. It still sends a key, which makes a replay of a success answer the first result.
func neverRepeat(ctx context.Context) context.Context {
	return context.WithValue(ctx, neverRepeatKey{}, true)
}
