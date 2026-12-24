package traderspost

import (
	"fmt"
	"strings"
	"testing"
)

func TestSecretsOfAModelAreMaskedWhereItIsPrinted(t *testing.T) {
	webhook := WebhookUrl{WebhookId: "w-1", Url: "https://webhooks.test/s3cret"}
	endpoint := StreamingEndpoint{Url: "wss://gateway.test/stream/market", Ticket: "s3cret"}

	for _, value := range []any{webhook, &webhook, endpoint, &endpoint, []WebhookUrl{webhook}, struct{ Result WebhookUrl }{webhook}} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			if printed := fmt.Sprintf(verb, value); strings.Contains(printed, "s3cret") || !strings.Contains(printed, "**********") {
				t.Errorf("%s of %T: %s", verb, value, printed)
			}
		}
	}
	if webhook.Url != "https://webhooks.test/s3cret" || endpoint.Ticket != "s3cret" {
		t.Error("printing changed the value")
	}
}
