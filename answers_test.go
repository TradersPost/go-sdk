package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/coder/websocket"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestAPatchInputReadFromJSONKeepsAnExplicitNullAndLeavesAnAbsentMemberOut(t *testing.T) {
	cases := []struct {
		model    func() any
		nullable string
	}{
		{func() any { return &ModifyOrderInput{} }, "quantity"},
		{func() any { return new(ModifyOrderInput) }, "limit_price"},
		{func() any { return &UpdateStrategyInput{} }, "strike_count"},
		{func() any { return &UpdateSubscriptionInput{} }, "sides"},
		{func() any { return &UpdateTradeInput{} }, "sides"},
	}
	for _, c := range cases {
		for _, body := range []string{`{}`, `{"` + c.nullable + `":null}`} {
			model := c.model()
			if err := json.Unmarshal([]byte(body), model); err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(model)
			if err != nil || string(encoded) != body {
				t.Errorf("%T read from %s is written as %s (%v)", model, body, encoded, err)
			}
		}
	}
}

func TestAWriteAnsweredWithNoResultOrPreviewIsADecodeError(t *testing.T) {
	for _, body := range []string{`{"dry_run":false,"result":null}`, `{"dry_run":false}`} {
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, body)})
		_, closed := client.Positions.Close(context.Background(), "c1", "AAPL", nil)
		enabled, toggled := client.Strategies.Enable(context.Background(), "s1", nil)
		for _, err := range []error{closed, toggled} {
			var apiErr *Error
			if !errors.As(err, &apiErr) || !errors.Is(err, ErrDecode) || !apiErr.OutcomeUnknown() || string(apiErr.Body) != body {
				t.Errorf("%s: want a decode error with the body and an unknown outcome, got %v", body, err)
			}
		}
		if enabled != nil {
			t.Errorf("%s: no result, got %+v", body, enabled)
		}
	}
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{"dry_run":true,"preview":null}`)})
	if preview, err := client.Positions.PreviewClose(context.Background(), "c1", "AAPL", nil); preview != nil || !errors.Is(err, ErrDecode) {
		t.Errorf("want a decode error, got %+v %v", preview, err)
	}
}

func TestADecodeErrorKeepsTheBodyUnlessTheAnswerHoldsASecret(t *testing.T) {
	const marker = "s3cret-marker"
	rotate := func(client *Client) error {
		_, err := client.Strategies.RotateWebhook(context.Background(), "s1", nil)
		return err
	}
	cases := []struct {
		name   string
		secret bool
		body   string
		call   func(*Client) error
	}{
		{"account", false, `{"id":5,"name":"` + marker + `"}`, func(c *Client) error { _, err := c.Account.Get(context.Background()); return err }},
		{"account that is null", false, `null`, func(c *Client) error { _, err := c.Account.Get(context.Background()); return err }},
		{"a write answered as a dry run", false, `{"dry_run":true,"result":{}}`, func(c *Client) error { _, err := c.Strategies.Enable(context.Background(), "s1", nil); return err }},
		{"get webhook", true, `{"url":["` + marker + `"]}`, func(c *Client) error { _, err := c.Strategies.GetWebhook(context.Background(), "s1"); return err }},
		{"rotate webhook", true, `{"dry_run":false,"result":{"url":["` + marker + `"]}}`, rotate},
		{"rotate answered as a dry run", true, `{"dry_run":true,"result":{"url":"` + marker + `"}}`, rotate},
		{"rotation replayed", true, `{"dry_run":false,"result":{"replayed":true,"note":"` + marker + `"}}`, rotate},
		{"streaming session", true, `{"endpoints":"` + marker + `"}`, func(c *Client) error { _, err := c.Streaming.Open(context.Background(), nil); return err }},
	}
	for _, c := range cases {
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, c.body)})
		err := c.call(client)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Errorf("%s: want an *Error, got %v", c.name, err)
			continue
		}
		if strings.Contains(apiErr.Error(), marker) {
			t.Errorf("%s: the message repeats the body: %v", c.name, err)
		}
		if !c.secret && string(apiErr.Body) != c.body {
			t.Errorf("%s: want the body, got %q", c.name, apiErr.Body)
		}
		if c.secret && (apiErr.Body != nil || apiErr.Unwrap() != nil || !strings.Contains(apiErr.Message, "body is left out")) {
			t.Errorf("%s: want no body and no cause, got %q %v %v", c.name, apiErr.Body, apiErr.Unwrap(), err)
		}
	}
}

func TestAnExpiryThatIsMissingUnreadableOrNotAheadConnectsAndSchedulesNoRenewal(t *testing.T) {
	past := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	for _, expiry := range []any{nil, "", "soon", 5, past} {
		g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
			greeting := map[string]any{"type": "hello", "session_id": "ses_1", "heartbeat_interval_ms": 25000}
			reauthorized := map[string]any{"type": "reauthorized", "id": "r1"}
			if expiry != nil {
				greeting["expires_at"], reauthorized["expires_at"] = expiry, expiry
			}
			send(ctx, conn, greeting)
			send(ctx, conn, reauthorized)
			send(ctx, conn, map[string]any{"type": "pong", "id": "p1"})
			<-ctx.Done()
		})
		clock := &instantClock{from: time.Now(), renewals: 1}
		sessions := &fakeSessions{url: wsURL(g)}
		seen, err := collect(t, NewStream(sessions, TradingStream, quiet(clock)...), isType("pong"))
		if err != nil || len(seen) != 3 || seen[0].StreamType() != "hello" || seen[1].StreamType() != "reauthorized" {
			t.Fatalf("expires_at %v: want hello, reauthorized and pong, got %v (%v)", expiry, seen, err)
		}
		if _, ok := seen[0].(*HelloMessage); !ok {
			t.Fatalf("expires_at %v: the hello is read, got %T", expiry, seen[0])
		}
		clock.mu.Lock()
		for _, wait := range clock.waits {
			if wait < 30*time.Minute && wait != streamHelloDeadline {
				t.Errorf("expires_at %v: a renewal was scheduled in %v", expiry, wait)
			}
		}
		clock.mu.Unlock()
	}
}

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, errors.New("body of ticket-123") }
func (brokenBody) Close() error             { return nil }

func clientRaising(t *testing.T, raise roundTripFunc) *Client {
	t.Helper()
	client, err := NewClient(WithToken("secret-token"), WithHTTPClient(&http.Client{Transport: raise}))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestAWriteWhoseHTTPClientFailsWithAnSDKErrorIsOfUnknownOutcome(t *testing.T) {
	for name, raised := range map[string]error{
		"sdk error": &Error{kind: ErrRateLimit, Message: "mine"},
		"wrapped":   errors.Join(errors.New("x"), &Error{kind: ErrInvalidArgument, Message: "mine"}),
		"plain":     errors.New("boom"),
	} {
		t.Run(name, func(t *testing.T) {
			client := clientRaising(t, func(*http.Request) (*http.Response, error) { return nil, raised })
			_, err := client.Strategies.RotateWebhook(context.Background(), "s1", nil, WithIdempotencyKey("key-1"))
			var failure *Error
			if !errors.As(err, &failure) || !failure.OutcomeUnknown() || failure.Retryable() || failure.IdempotencyKey != "key-1" {
				t.Fatalf("got %#v", failure)
			}
			if !errors.Is(err, raised) {
				t.Fatal("the cause is lost")
			}
		})
	}
}

func TestTheTextOfACallersHTTPClientErrorIsNotPrinted(t *testing.T) {
	client := clientRaising(t, func(*http.Request) (*http.Response, error) {
		return nil, errors.Join(errors.New("saw Bearer secret-token"), context.Canceled, syscall.ECONNRESET)
	})
	_, err := client.Strategies.GetWebhook(context.Background(), "s1")
	if text := err.Error(); strings.Contains(text, "secret-token") || !strings.Contains(text, "*errors.joinError") ||
		!strings.Contains(text, "context canceled") || !strings.Contains(text, syscall.ECONNRESET.Error()) {
		t.Fatal(text)
	}
	if !errors.Is(err, context.Canceled) || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatal("the chain is lost")
	}

	client = clientRaising(t, func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: brokenBody{}, Request: r}, nil
	})
	_, err = client.Strategies.GetWebhook(context.Background(), "s1")
	if err == nil || strings.Contains(err.Error(), "ticket-123") {
		t.Fatal(err)
	}

	oauth, buildErr := NewOAuth(OAuthConfig{ClientID: "c", HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("saw code-123")
	})}})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	_, err = oauth.Discover(context.Background())
	if err == nil || strings.Contains(err.Error(), "code-123") {
		t.Fatal(err)
	}
}

func TestARotationWithoutAURLSaysTheSecretWasNotReplayed(t *testing.T) {
	bodies := map[string]string{
		"missing":   `{"result":{"id":"s1"}}`,
		"null":      `{"result":{"id":"s1","url":null}}`,
		"empty":     `{"result":{"id":"s1","url":""}}`,
		"no result": `{"result":null}`,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, body)})
			_, err := client.Strategies.RotateWebhook(context.Background(), "s1", nil)
			var failure *Error
			if !errors.As(err, &failure) || failure.Code != "secret_not_replayed" || failure.OutcomeUnknown() || failure.Retryable() {
				t.Fatal(err)
			}
			if strings.Contains(err.Error(), "already") || !strings.Contains(err.Error(), "GetWebhook") {
				t.Fatal(err)
			}
		})
	}
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{"result":{}}`, "Idempotent-Replayed", "true")})
	_, err := client.Strategies.RotateWebhook(context.Background(), "s1", nil)
	if err == nil || !strings.Contains(err.Error(), "already") {
		t.Fatal(err)
	}
}

func TestAProblemWithErrorsIsReadFromItsJSON(t *testing.T) {
	for _, entry := range []string{`{"field":"quantity","message":"must be positive"}`, `{"code":"missing_ticker","title":"No ticker","description":null}`} {
		body := `{"type":"about:blank","title":"t","status":422,"code":"c","detail":"d","errors":[` + entry + `]}`
		var problem, again Problem
		if err := json.Unmarshal([]byte(body), &problem); err != nil {
			t.Fatalf("%s: %v", entry, err)
		}
		stored, err := json.Marshal(&problem)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(stored, &again); err != nil {
			t.Fatalf("%s: %v", stored, err)
		}
		if len(again.Errors) != 1 || !reflect.DeepEqual(problem.Errors, again.Errors) {
			t.Errorf("%s: read back %#v", stored, again.Errors)
		}
	}
}

// A union picks its variant by refusing unknown fields, which does not reach inside a type with its own UnmarshalJSON.
func TestNoVariantOfAUnionReadsItself(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	reads, unions, structs := map[string]bool{}, map[string]bool{}, map[string]*ast.StructType{}
	for _, name := range files {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			switch declared := declaration.(type) {
			case *ast.FuncDecl:
				if declared.Recv == nil {
					continue
				}
				star, ok := declared.Recv.List[0].Type.(*ast.StarExpr)
				if !ok {
					continue
				}
				switch declared.Name.Name {
				case "UnmarshalJSON":
					reads[star.X.(*ast.Ident).Name] = true
				case "GetActualInstance":
					unions[star.X.(*ast.Ident).Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range declared.Specs {
					if named, ok := spec.(*ast.TypeSpec); ok {
						if shape, ok := named.Type.(*ast.StructType); ok {
							structs[named.Name.Name] = shape
						}
					}
				}
			}
		}
	}
	if len(unions) < 2 {
		t.Fatalf("found %d unions", len(unions))
	}
	for union := range unions {
		for _, field := range structs[union].Fields.List {
			variant := field.Type.(*ast.StarExpr).X.(*ast.Ident).Name
			if reads[variant] {
				t.Errorf("%s: its variant %s has its own UnmarshalJSON", union, variant)
			}
		}
	}
}

// The API would refuse an empty filter with a 422: the SDK refuses it before it is sent.
func TestAListFilterThatNamesNothingIsRefusedBeforeAnythingIsSent(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{}`)})
	for _, value := range []string{"", " , "} {
		_, cancelled := client.Orders.CancelAll(context.Background(), "a", &CancelAllConnectionAccountOrdersParams{Symbols: Ptr(value)})
		_, closed := client.Positions.CloseAll(context.Background(), "a", &CloseAllConnectionAccountPositionsParams{AssetClasses: Ptr(value)})
		for _, err := range []error{cancelled, closed} {
			var failure *Error
			if !errors.As(err, &failure) || !errors.Is(err, ErrInvalidArgument) || failure.OutcomeUnknown() || failure.Retryable() {
				t.Fatalf("%q: %v", value, err)
			}
		}
	}
	if len(recorder.requests) != 0 {
		t.Fatal("something was sent")
	}
}

func TestARedirectThatIsNotAnAddressIsNotRepeated(t *testing.T) {
	_, err := ParseCallback("https://app.example/%zz?code=the-code&state=the-state", "the-state", "https://issuer.example")
	if !errors.Is(err, ErrInvalidArgument) || strings.Contains(err.Error(), "the-code") || strings.Contains(err.Error(), "the-state") || errors.Unwrap(err) != nil {
		t.Fatalf("want a fixed message and no cause, got %v (cause %v)", err, errors.Unwrap(err))
	}
}
