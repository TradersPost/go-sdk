package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestParseDecimalKeepsEveryDigitAndRefusesWhatIsNotAPlainDecimal(t *testing.T) {
	for _, ok := range []string{"0", "10", "-2.50", "0.1", "0.30000000000000004", "123456789012345678901234567890.000000000000000000001", "0.000000000000000000000000000001"} {
		got, err := ParseDecimal(ok)
		if err != nil || got.String() != ok {
			t.Errorf("%q: want it unchanged, got %q %v", ok, got, err)
		}
	}
	for _, bad := range []string{"", "1e5", "1E-7", "+1", ".5", "1.", "1,5", " 1", "1 ", "NaN", "Inf", "--1", "0x10", "1.2.3"} {
		if got, err := ParseDecimal(bad); err == nil {
			t.Errorf("%q: want a refusal, got %q", bad, got)
		}
	}
}

func TestANegativeZeroIsWrittenAsZero(t *testing.T) {
	for in, want := range map[string]string{"-0": "0", "-0.00": "0.00", "-0.0": "0.0", "-0.1": "-0.1"} {
		got, err := ParseDecimal(in)
		if err != nil || got.String() != want {
			t.Errorf("%q: want %q, got %q %v", in, want, got, err)
		}
	}
	encoded, err := json.Marshal(Decimal("-0.0"))
	if err != nil || string(encoded) != `"0.0"` {
		t.Errorf("a negative zero is sent as zero, got %s %v", encoded, err)
	}
}

func TestADecimalIsSentAsTheExactStringAndAnInvalidOneIsRefusedBeforeSending(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, problem(500, "boom", ""))})
	input := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeMarket, Quantity: Ptr(Decimal("0.30000000000000004")), LimitPrice: Ptr(Decimal("123456789012345678901234567890.000000000000000000001"))}

	_, _ = client.Orders.Create(context.Background(), "acc-1", input, nil)
	seen := recorder.seen()[0]
	body := seen.Body
	if !strings.Contains(string(body), `"quantity":"0.30000000000000004"`) || !strings.Contains(string(body), `"limit_price":"123456789012345678901234567890.000000000000000000001"`) {
		t.Fatalf("the digits must be sent as they are: %s", body)
	}

	input.Quantity = Ptr(Decimal("1e5"))
	_, err := client.Orders.Create(context.Background(), "acc-1", input, nil)
	if !errors.Is(err, ErrInvalidArgument) || len(recorder.seen()) != 1 {
		t.Fatalf("a decimal in scientific notation is refused before anything is sent: %v", err)
	}
}
