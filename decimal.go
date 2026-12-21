package traderspost

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Decimal is a decimal amount an input sends (a quantity, a price, a percentage): a string of digits with an optional minus sign and
// fraction, "10", "0.1", "-2.50". The API answers its amounts as strings too, so nothing is lost to a float. It has no constructor from a
// float on purpose: 0.1 + 0.2 is not 0.3 in one, and an order is not the place to find out.
//
//	order := traderspost.CreateOrderInput{Quantity: traderspost.Ptr(traderspost.Decimal("0.25"))}
//
// A Decimal that is not a plain decimal ("1e5", "+1", ".5", "abc") makes the call fail with ErrInvalidArgument before anything is sent.
// ParseDecimal checks one earlier, and writes a negative zero as zero.
type Decimal string

// ParseDecimal is the Decimal of text: digits with an optional leading minus and an optional fraction, no exponent, no sign other than
// the minus, no spaces. A negative zero ("-0", "-0.00") is written without its sign, because an amount of nothing has no direction.
func ParseDecimal(text string) (Decimal, error) {
	if !isPlainDecimal(text) {
		return "", fmt.Errorf("traderspost: %q is not a decimal amount (digits with an optional minus and fraction, no exponent)", text)
	}
	if strings.HasPrefix(text, "-") && strings.Trim(text[1:], "0.") == "" {
		text = text[1:]
	}
	return Decimal(text), nil
}

// String is the amount as the API reads it.
func (d Decimal) String() string {
	return string(d)
}

// MarshalJSON writes the amount as a JSON string, after checking it is a plain decimal (and writing a negative zero as zero).
func (d Decimal) MarshalJSON() ([]byte, error) {
	parsed, err := ParseDecimal(string(d))
	if err != nil {
		return nil, err
	}
	return json.Marshal(string(parsed))
}

func isPlainDecimal(text string) bool {
	digits := strings.TrimPrefix(text, "-")
	whole, fraction, hasFraction := strings.Cut(digits, ".")
	return allDigits(whole) && (!hasFraction || allDigits(fraction))
}

func allDigits(text string) bool {
	if text == "" {
		return false
	}
	for i := 0; i < len(text); i++ {
		if text[i] < '0' || text[i] > '9' {
			return false
		}
	}
	return true
}
