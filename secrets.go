package traderspost

import "fmt"

// A webhook's address and a streaming ticket are secrets: whoever holds one can use it. They are masked wherever fmt prints the model,
// by every verb and inside another value. The fields themselves, and the JSON of the model, keep them.
const masked = "**********"

// Format prints the model with its address masked.
func (o WebhookUrl) Format(state fmt.State, verb rune) {
	type WebhookUrl_ WebhookUrl
	shown := WebhookUrl_(o)
	shown.Url = masked
	_, _ = fmt.Fprintf(state, fmt.FormatString(state, verb), shown)
}

// Format prints the model with its ticket masked.
func (o StreamingEndpoint) Format(state fmt.State, verb rune) {
	type StreamingEndpoint_ StreamingEndpoint
	shown := StreamingEndpoint_(o)
	shown.Ticket = masked
	_, _ = fmt.Fprintf(state, fmt.FormatString(state, verb), shown)
}
