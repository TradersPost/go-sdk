package traderspost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// Ptr is a pointer to a copy of v: the way to set an optional parameter, as in &ListStrategiesParams{Owned: Ptr(true)}.
func Ptr[T any](v T) *T {
	return &v
}

// checkIDs refuses an identifier of a path that would call another route: `.../orders/` is not one order, and "." and ".." are
// resolved away. Nothing is sent.
func checkIDs(ids ...string) error {
	for _, id := range ids {
		if id == "" || id == "." || id == ".." {
			return &Error{kind: ErrInvalidArgument, Message: `an id in the path of this call is empty, "." or ".."`}
		}
	}
	return nil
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

func recordResponse(ctx context.Context, response *http.Response, err error) {
	// An answer that was cut off is no answer, whatever status it began with.
	if response == nil || cutOff(response, err) {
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
	if response == nil || response.StatusCode >= 300 || cutOff(response, err) {
		return convertError(response, err)
	}
	// The generated code has read the body into memory already, so this cannot fail.
	body, _ := io.ReadAll(response.Body)
	_ = response.Body.Close()
	response.Body = io.NopCloser(bytes.NewReader(body)) // an error may keep it
	if _, rotation := into.(*genStrategiesWebhookRotateWritten); rotation {
		if lost, replayed := rotationLost(body); lost {
			message := rotationWithoutURL
			if replayed || strings.EqualFold(response.Header.Get("Idempotent-Replayed"), "true") {
				message = secretNotReplayed
			}
			return &Error{StatusCode: response.StatusCode, Code: "secret_not_replayed", Message: message + bodyLeftOut, RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, IdempotencyKey: keyOf(response)}
		}
	}
	decodeErr := json.Unmarshal(body, into)
	// `null`, and a write without what it came to, decode into an empty model and answer nothing.
	if decodeErr == nil && !hasOutcome(body) {
		decodeErr = errors.New("the answer has no result")
	}
	if decodeErr != nil {
		return decodeError(response, "the answer is not what the API documents", decodeErr)
	}
	return nil
}

// hasOutcome says whether a write's answer holds what it names: a result, or the preview of a dry run.
func hasOutcome(body []byte) bool {
	var answer struct {
		DryRun  bool            `json:"dry_run"`
		Result  json.RawMessage `json:"result"`
		Preview json.RawMessage `json:"preview"`
	}
	if json.Unmarshal(body, &answer) != nil {
		return false
	}
	outcome := answer.Result
	if answer.DryRun {
		outcome = answer.Preview
	}
	return len(outcome) != 0 && string(outcome) != "null"
}

const bodyLeftOut = "; the body is left out, as it holds a secret"

// holdsSecret is true for the operations whose success answer holds a secret (a webhook address, a stream ticket): no error keeps it.
func holdsSecret(response *http.Response) bool {
	if response.Request == nil {
		return true
	}
	path := response.Request.URL.Path
	return strings.HasSuffix(path, "/webhook") || strings.HasSuffix(path, "/rotate-webhook") || strings.HasSuffix(path, "/streaming/sessions")
}

// decodeError is every error about a success answer that cannot be taken. It keeps the body and the cause (a parser's error may quote
// the document), except of an answer that holds a secret.
func decodeError(response *http.Response, message string, cause error) *Error {
	failure := &Error{kind: ErrDecode, StatusCode: response.StatusCode, Message: message, RequestID: response.Header.Get("X-Request-Id"), Header: response.Header, IdempotencyKey: keyOf(response), outcomeUnknown: keyOf(response) != ""}
	if holdsSecret(response) {
		failure.Message += bodyLeftOut
		return failure
	}
	failure.cause = cause
	if response.Body != nil {
		failure.Body, _ = io.ReadAll(response.Body)
		response.Body = io.NopCloser(bytes.NewReader(failure.Body))
	}
	return failure
}

const (
	secretNotReplayed  = "the webhook was already rotated: the answer to a repeated Idempotency-Key leaves out the new URL. " + readTheWebhook
	rotationWithoutURL = "the answer to the rotation had no URL. " + readTheWebhook
	readTheWebhook     = "Read it with Strategies.GetWebhook; do not rotate again with a new key, which replaces the URL again"
)

// rotationLost says whether body, the answer to a rotation that is not a dry run, is without a usable address, and whether it says
// that the rotation had been applied before (a repeated key: the address is a secret and is not kept for retries).
func rotationLost(body []byte) (lost, replayed bool) {
	var answer struct {
		DryRun bool `json:"dry_run"`
		Result struct {
			Replayed bool `json:"replayed"`
			URL      any  `json:"url"`
		} `json:"result"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.DryRun {
		return false, false
	}
	address, _ := answer.Result.URL.(string)
	return address == "", answer.Result.Replayed
}

// unexpectedAnswer is the error of an answer that is the other one of the two of a write that may be a dry run.
func unexpectedAnswer(response *http.Response, message string) error {
	return decodeError(response, message, nil)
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
