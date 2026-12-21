package traderspost

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestAnEnumValueOfALaterVersionIsKeptRawAndIsSentBackUnchanged(t *testing.T) {
	var account AccountDetails
	if err := json.Unmarshal([]byte(`{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"Wage Capital","status":"a_status_added_later","timezone":"America/New_York","is_active":true}`), &account); err != nil {
		t.Fatal(err)
	}
	if string(account.Status) != "a_status_added_later" || account.Status.IsValid() {
		t.Fatalf("the raw value is kept and is not one this version knows: %q", account.Status)
	}
	encoded, err := json.Marshal(account)
	if err != nil || !strings.Contains(string(encoded), `"status":"a_status_added_later"`) {
		t.Fatalf("the raw value goes back as it came: %s %v", encoded, err)
	}

	var side OrderSide
	if err := json.Unmarshal([]byte(`"a_side_added_later"`), &side); err != nil || side != OrderSide("a_side_added_later") {
		t.Fatalf("an input enum keeps a value it does not know: %q %v", side, err)
	}
}

func TestTheIdOfAModelGoesBackIntoACallAsItIs(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, strategyJSON("Momentum")), answer(500, problem(500, "boom", ""))})

	strategy, err := client.Strategies.Get(context.Background(), "b80bb774-0288-4fda-81f2-01890375a60c")
	if err != nil {
		t.Fatal(err)
	}
	// strategy.Id is a string, and a string is what every parameter that takes a record id takes: this compiles and sends it.
	_, _ = client.Strategies.Enable(context.Background(), strategy.Id, nil)
	if got := recorder.seen()[1].Path; got != "/v1/strategies/"+strategy.Id+"/enable" {
		t.Fatalf("unexpected path %s", got)
	}
}
