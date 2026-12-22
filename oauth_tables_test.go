package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// The shared behaviour tables of testdata/oauth_vectors.json, which all nine SDKs drive: nothing of them is copied into this file.
type oauthTables struct {
	CapSeconds int64 `json:"capSeconds"`
	Addresses  struct {
		Cases []struct {
			Name string `json:"name"`
			URL  string `json:"url"`
			OK   bool   `json:"ok"`
		} `json:"cases"`
	} `json:"addresses"`
	Lifetimes struct {
		Cases []map[string]json.RawMessage `json:"cases"`
	} `json:"lifetimes"`
	RetryAfter struct {
		Cases []struct {
			Name   string          `json:"name"`
			Header string          `json:"header"`
			Expect json.RawMessage `json:"expect"`
		} `json:"cases"`
	} `json:"retryAfter"`
	Tokens struct {
		Cases []struct {
			Name    string          `json:"name"`
			Body    json.RawMessage `json:"body"`
			Failure string          `json:"failure"`
			Expect  struct {
				AccessToken  string  `json:"accessToken"`
				TokenType    string  `json:"tokenType"`
				RefreshToken *string `json:"refreshToken"`
				Scopes       []Scope `json:"scopes"`
				Expires      string  `json:"expires"`
			} `json:"expect"`
		} `json:"cases"`
	} `json:"tokens"`
	Registrations struct {
		Cases []struct {
			Name    string          `json:"name"`
			Body    json.RawMessage `json:"body"`
			Failure string          `json:"failure"`
			Expect  struct {
				ClientID     string  `json:"clientId"`
				ClientSecret *string `json:"clientSecret"`
			} `json:"expect"`
		} `json:"cases"`
	} `json:"registrations"`
	ClientMetadata struct {
		Cases []struct {
			Name         string   `json:"name"`
			ClientID     string   `json:"clientId"`
			ClientName   string   `json:"clientName"`
			RedirectURIs []string `json:"redirectUris"`
			OK           bool     `json:"ok"`
		} `json:"cases"`
	} `json:"clientMetadata"`
	API struct {
		Operations                 map[string]map[string]*string `json:"operations"`
		Types                      map[string]map[string]*string `json:"types"`
		ErrorCodes                 []string                      `json:"errorCodes"`
		ErrorCodeNames             map[string]map[string]*string `json:"errorCodeNames"`
		ErrorFields                map[string]map[string]*string `json:"errorFields"`
		TokenSetFields             map[string]map[string]*string `json:"tokenSetFields"`
		AuthorizationRequestFields map[string]map[string]*string `json:"authorizationRequestFields"`
		RegisteredClientFields     map[string]map[string]*string `json:"registeredClientFields"`
		Scopes                     map[string]map[string]*string `json:"scopes"`
	} `json:"api"`
}

func loadTables(t *testing.T) oauthTables {
	t.Helper()
	raw, err := os.ReadFile("testdata/oauth_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var tables oauthTables
	if err := json.Unmarshal(raw, &tables); err != nil {
		t.Fatal(err)
	}
	return tables
}

// sameDuration is true when got is within two seconds of want.
func sameDuration(got, want time.Duration) bool {
	return got > want-2*time.Second && got < want+2*time.Second
}

func TestTheCapIsTenYears(t *testing.T) {
	if cap := loadTables(t).CapSeconds; cap != 315360000 {
		t.Fatalf("the shared cap is %d seconds", cap)
	}
}

func TestEveryAddressOfTheTableIsAcceptedOrRefusedAsTheHelpersAndTheResourceAddress(t *testing.T) {
	tables := loadTables(t)
	if len(tables.Addresses.Cases) == 0 {
		t.Fatal("no addresses")
	}
	for _, c := range tables.Addresses.Cases {
		for place, build := range map[string]func(string) OAuthConfig{
			"the base URL":               func(u string) OAuthConfig { return OAuthConfig{ClientID: "a", BaseURL: u} },
			"the token endpoint":         func(u string) OAuthConfig { return OAuthConfig{ClientID: "a", TokenEndpoint: u} },
			"the authorization endpoint": func(u string) OAuthConfig { return OAuthConfig{ClientID: "a", AuthorizationEndpoint: u} },
			"the registration endpoint":  func(u string) OAuthConfig { return OAuthConfig{ClientID: "a", RegistrationEndpoint: u} },
		} {
			// An empty value of a Go struct field is "not set": the helpers use their default (the production API) for it, so
			// "empty" is accepted here and refused only where it is an argument (the resource address below).
			ok := c.OK || c.URL == ""
			_, err := NewOAuth(build(c.URL))
			switch {
			case ok && err != nil:
				t.Errorf("%s as %s is refused: %v", c.Name, place, err)
			case !ok && !errors.Is(err, ErrConfiguration):
				t.Errorf("%s as %s: want a configuration error, got %v", c.Name, place, err)
			}
			if err != nil && strings.Contains(err.Error(), "pw") {
				t.Errorf("%s as %s shows the password: %v", c.Name, place, err)
			}
		}

		// The argument of ProtectedResourceAt: an accepted one reaches the server (and fails there, nothing listens), a refused one is
		// an invalid argument at once.
		o, err := NewOAuth(OAuthConfig{ClientID: "a"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		_, err = o.ProtectedResourceAt(ctx, c.URL)
		cancel()
		switch {
		case c.OK && errors.Is(err, ErrInvalidArgument), c.OK && errors.Is(err, ErrConfiguration):
			t.Errorf("%s as the resource address is refused: %v", c.Name, err)
		case !c.OK && !errors.Is(err, ErrInvalidArgument):
			t.Errorf("%s as the resource address: want an invalid argument, got %v", c.Name, err)
		}
		if err != nil && strings.Contains(err.Error(), "pw") {
			t.Errorf("%s as the resource address shows the password: %v", c.Name, err)
		}
	}
}

// answerBody is the body of a case of lifetimes: the access token and, unless the case says it is absent, the expires_in as written.
func answerBody(c map[string]json.RawMessage) string {
	body := `{"access_token":"at"`
	if _, absent := c["absent"]; !absent {
		body += `,"expires_in":` + string(c["expiresIn"])
	}
	return body + "}"
}

func TestEveryLifetimeOfTheTableGivesItsExpiry(t *testing.T) {
	tables := loadTables(t)
	if len(tables.Lifetimes.Cases) == 0 {
		t.Fatal("no lifetimes")
	}
	cap := time.Duration(tables.CapSeconds) * time.Second
	for _, c := range tables.Lifetimes.Cases {
		var name, expect string
		_ = json.Unmarshal(c["name"], &name)
		server := newOAuthServer(t, 200, answerBody(c))
		set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var seconds float64
		if json.Unmarshal(c["expect"], &seconds) == nil {
			if !sameDuration(time.Until(set.ExpiresAt), time.Duration(seconds*float64(time.Second))) || set.Expired(0) || !set.Expired(time.Duration(seconds+60)*time.Second) {
				t.Errorf("%s: expires at %v, want in %vs", name, set.ExpiresAt, seconds)
			}
			continue
		}
		_ = json.Unmarshal(c["expect"], &expect)
		switch expect {
		case "now":
			if set.ExpiresAt.IsZero() || !set.Expired(0) {
				t.Errorf("%s: want expired now, got %v", name, set.ExpiresAt)
			}
		case "none":
			if !set.ExpiresAt.IsZero() || set.Expired(1<<62) {
				t.Errorf("%s: want no expiry, got %v", name, set.ExpiresAt)
			}
		case "capped":
			if !sameDuration(time.Until(set.ExpiresAt), cap) {
				t.Errorf("%s: want the cap, got %v", name, time.Until(set.ExpiresAt))
			}
		default:
			t.Fatalf("%s: unknown expectation %s", name, c["expect"])
		}
	}
}

// waitOf is the wait a case of retryAfter expects.
func waitOf(t *testing.T, expect json.RawMessage, capSeconds int64) time.Duration {
	t.Helper()
	var seconds float64
	if json.Unmarshal(expect, &seconds) == nil {
		return time.Duration(seconds) * time.Second
	}
	var word string
	_ = json.Unmarshal(expect, &word)
	switch word {
	case "none":
		return 0
	case "capped":
		return time.Duration(capSeconds) * time.Second
	}
	t.Fatalf("unknown expectation %s", expect)
	return 0
}

func TestEveryRetryAfterOfTheTableIsReadByTheOAuthEndpointsAndByTheClient(t *testing.T) {
	tables := loadTables(t)
	if len(tables.RetryAfter.Cases) == 0 {
		t.Fatal("no retry-after cases")
	}
	for _, c := range tables.RetryAfter.Cases {
		want := waitOf(t, c.Expect, tables.CapSeconds)
		server := newOAuthServer(t, 429, `{"error":"temporarily_unavailable"}`)
		server.header.Set("Retry-After", c.Header)
		_, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		var refusal *OAuthError
		if !errors.As(err, &refusal) || refusal.RetryAfter != want {
			t.Errorf("%s at the OAuth endpoint: %v, want %v", c.Name, err, want)
		}

		response := &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {c.Header}}}
		if apiErr := newAPIError(response, []byte(`{}`)); apiErr.RetryAfter != want {
			t.Errorf("%s in the client: %v, want %v", c.Name, apiErr.RetryAfter, want)
		}
	}
}

func TestEveryTokenAnswerOfTheTableGivesTheTokensOrABadResponse(t *testing.T) {
	tables := loadTables(t)
	if len(tables.Tokens.Cases) == 0 {
		t.Fatal("no token cases")
	}
	vectors := loadVectors(t)
	for _, c := range tables.Tokens.Cases {
		server := newOAuthServer(t, 200, string(c.Body))
		set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Exchange(context.Background(), ExchangeParams{Code: "c", RedirectURI: "https://a.example/cb", CodeVerifier: vectors.PKCE.Verifier})
		if c.Failure != "" {
			var refusal *OAuthError
			if !errors.As(err, &refusal) || refusal.Code != c.Failure {
				t.Errorf("%s: want %s, got %v %v", c.Name, c.Failure, set, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.Name, err)
			continue
		}
		wantRefresh := ""
		if c.Expect.RefreshToken != nil {
			wantRefresh = *c.Expect.RefreshToken
		}
		if set.AccessToken != c.Expect.AccessToken || set.TokenType != c.Expect.TokenType || set.RefreshToken != wantRefresh || len(set.Scopes) != len(c.Expect.Scopes) || (len(set.Scopes) > 0 && !reflect.DeepEqual(set.Scopes, c.Expect.Scopes)) {
			t.Errorf("%s: got %+v, want %+v", c.Name, set, c.Expect)
		}
		if (c.Expect.Expires == "set") == set.ExpiresAt.IsZero() {
			t.Errorf("%s: expires %q but ExpiresAt is %v", c.Name, c.Expect.Expires, set.ExpiresAt)
		}
	}
}

func TestEveryRegistrationAnswerOfTheTableGivesTheClientOrABadResponse(t *testing.T) {
	tables := loadTables(t)
	if len(tables.Registrations.Cases) == 0 {
		t.Fatal("no registration cases")
	}
	for _, c := range tables.Registrations.Cases {
		server := newOAuthServer(t, 201, string(c.Body))
		registered, err := newOAuth(t, server, OAuthConfig{}).Register(context.Background(), ClientRegistration{RedirectURIs: []string{"https://app.example/cb"}})
		if c.Failure != "" {
			var refusal *OAuthError
			if !errors.As(err, &refusal) || refusal.Code != c.Failure {
				t.Errorf("%s: want %s, got %v %v", c.Name, c.Failure, registered, err)
			}
			continue
		}
		wantSecret := ""
		if c.Expect.ClientSecret != nil {
			wantSecret = *c.Expect.ClientSecret
		}
		if err != nil || registered.ClientID != c.Expect.ClientID || registered.ClientSecret != wantSecret {
			t.Errorf("%s: %+v %v", c.Name, registered, err)
		}
	}
}

func TestEveryClientMetadataDocumentOfTheTableIsWrittenOrRefused(t *testing.T) {
	tables := loadTables(t)
	if len(tables.ClientMetadata.Cases) == 0 {
		t.Fatal("no client metadata cases")
	}
	for _, c := range tables.ClientMetadata.Cases {
		_, err := ClientMetadataDocument{ClientID: c.ClientID, ClientName: c.ClientName, RedirectURIs: c.RedirectURIs}.JSON()
		switch {
		case c.OK && err != nil:
			t.Errorf("%s: refused: %v", c.Name, err)
		case !c.OK && !errors.Is(err, ErrInvalidArgument):
			t.Errorf("%s: want an invalid argument, got %v", c.Name, err)
		}
	}
}

// The public API as the manifest names it for Go: each name is referenced in code, so a rename breaks the build, and the manifest is
// read to prove the names here are exactly the ones every SDK promises.
func TestThePublicNamesAreTheOnesOfTheManifest(t *testing.T) {
	api := loadTables(t).API
	namesOf := func(table map[string]map[string]*string) []string {
		var names []string
		for _, spellings := range table {
			if name := spellings["go"]; name != nil {
				names = append(names, *name)
			}
		}
		sort.Strings(names)
		return names
	}
	same := func(what string, got []string, table map[string]map[string]*string) {
		t.Helper()
		sort.Strings(got)
		if want := namesOf(table); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the test has %v, the manifest %v", what, got, want)
		}
	}
	keys := func(m map[string]any) []string {
		var names []string
		for name := range m {
			names = append(names, name)
		}
		return names
	}

	operations := map[string]any{
		"NewOAuth":                NewOAuth,
		"WithMetadata":            OAuthConfig.WithMetadata,
		"Discover":                (*OAuth).Discover,
		"ProtectedResource":       (*OAuth).ProtectedResource,
		"ProtectedResourceAt":     (*OAuth).ProtectedResourceAt,
		"ResourceMetadataURL":     ResourceMetadataURL,
		"NewCodeVerifier":         NewCodeVerifier,
		"CodeChallenge":           CodeChallenge,
		"NewAuthorizationRequest": (*OAuth).NewAuthorizationRequest,
		"ParseCallback":           ParseCallback,
		"Exchange":                (*OAuth).Exchange,
		"Refresh":                 (*OAuth).Refresh,
		"Register":                (*OAuth).Register,
		"JSON":                    ClientMetadataDocument.JSON,
		"DefaultScopes":           DefaultScopes,
		"Expired":                 TokenSet.Expired,
	}
	same("operations", keys(operations), api.Operations)
	for name, value := range operations {
		if reflect.TypeOf(value).Kind() != reflect.Func {
			t.Errorf("%s is not a function", name)
		}
	}

	types := map[string]reflect.Type{
		"OAuth":                     reflect.TypeOf(OAuth{}),
		"OAuthConfig":               reflect.TypeOf(OAuthConfig{}),
		"OAuthError":                reflect.TypeOf(OAuthError{}),
		"OAuthMetadata":             reflect.TypeOf(OAuthMetadata{}),
		"ProtectedResourceMetadata": reflect.TypeOf(ProtectedResourceMetadata{}),
		"RegisteredClient":          reflect.TypeOf(RegisteredClient{}),
		"ClientMetadataDocument":    reflect.TypeOf(ClientMetadataDocument{}),
		"AuthorizationRequest":      reflect.TypeOf(AuthorizationRequest{}),
		"TokenSet":                  reflect.TypeOf(TokenSet{}),
		"Scope":                     reflect.TypeOf(Scope("")),
		"ClientAuthMethod":          reflect.TypeOf(ClientAuthMethod("")),
	}
	var typeNames []string
	for name := range types {
		typeNames = append(typeNames, name)
	}
	same("types", typeNames, api.Types)
	for name, typ := range types {
		if typ.Name() != name {
			t.Errorf("type %s is called %s", name, typ.Name())
		}
	}

	fields := func(typ reflect.Type, table map[string]map[string]*string) {
		t.Helper()
		var names []string
		for _, spellings := range table {
			if name := spellings["go"]; name != nil {
				names = append(names, *name)
			}
		}
		for _, name := range names {
			if _, ok := typ.FieldByName(name); !ok {
				t.Errorf("%s has no field %s", typ.Name(), name)
			}
		}
	}
	fields(reflect.TypeOf(OAuthError{}), api.ErrorFields)
	fields(reflect.TypeOf(TokenSet{}), api.TokenSetFields)
	fields(reflect.TypeOf(AuthorizationRequest{}), api.AuthorizationRequestFields)
	fields(reflect.TypeOf(RegisteredClient{}), api.RegisteredClientFields)

	// The error codes: the manifest's own names, spelled as the constants of the SDK, with the values every SDK shares.
	codes := map[string]string{"OAuthStateMismatch": OAuthStateMismatch, "OAuthIssuerMismatch": OAuthIssuerMismatch, "OAuthMissingCode": OAuthMissingCode, "OAuthBadResponse": OAuthBadResponse}
	if len(api.ErrorCodes) != len(codes) {
		t.Errorf("the manifest has %d error codes, the test %d", len(api.ErrorCodes), len(codes))
	}
	for _, code := range api.ErrorCodes {
		spelling := api.ErrorCodeNames[code]["go"]
		if spelling == nil || codes[*spelling] != code {
			t.Errorf("error code %s: the constant %v is %q", code, spelling, codes[*spelling])
		}
	}

	// The scopes, with their strings, and the defaults helper.
	scopes := map[string]Scope{"ScopeReadAccount": ScopeReadAccount, "ScopeReadTrading": ScopeReadTrading, "ScopeWriteConfig": ScopeWriteConfig, "ScopeWriteTradingPaper": ScopeWriteTradingPaper, "ScopeWriteTradingLive": ScopeWriteTradingLive, "ScopeStreamMarket": ScopeStreamMarket, "ScopeStreamTrading": ScopeStreamTrading}
	listed := 0
	for value, spellings := range api.Scopes {
		name := spellings["go"]
		if name == nil {
			continue
		}
		if *name == "DefaultScopes" {
			if got, want := DefaultScopes(), loadVectors(t).DefaultScopes; !reflect.DeepEqual(got, want) {
				t.Errorf("DefaultScopes is %v, want %v", got, want)
			}
			continue
		}
		listed++
		if string(scopes[*name]) != value {
			t.Errorf("scope %s is %q, want %q", *name, scopes[*name], value)
		}
	}
	if listed != len(scopes) {
		t.Errorf("the manifest lists %d scope members, the test %d", listed, len(scopes))
	}
}
