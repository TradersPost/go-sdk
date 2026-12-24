package traderspost

import (
	"bytes"
	"encoding/json"
	"strconv"
	"time"
)

// StreamMessage is what a Stream delivers: one of the *Message types below. Switch on the type:
//
//	switch m := message.(type) {
//	case *traderspost.QuoteMessage:
//		fmt.Println(m.Data.Symbol, m.Data.Last)
//	case *traderspost.UnknownMessage:
//		// a message type of a later version of the API: m.Raw() is its JSON
//	}
type StreamMessage interface {
	// StreamType is the `type` of the message on the wire (`quote`, `order`, ...).
	StreamType() string
	// Raw is the JSON of the message exactly as the gateway sent it (nil for the messages the client makes itself).
	Raw() json.RawMessage
}

type streamBase struct {
	Type string    `json:"type"`
	Ts   time.Time `json:"ts"`
	raw  json.RawMessage
}

func (b *streamBase) StreamType() string   { return b.Type }
func (b *streamBase) Raw() json.RawMessage { return b.raw }
func (b *streamBase) setRaw(r []byte)      { b.raw = append(json.RawMessage(nil), r...) }

type rawSetter interface{ setRaw([]byte) }

// StreamAccountState is the state of one broker connection of a stream (`active`, `reconnecting`, `down`, `closed`, ...): a value of a
// later version of the API is kept as it is.
type StreamAccountState string

// The states this version knows.
const (
	StreamStateActive       StreamAccountState = "active"
	StreamStateReconnecting StreamAccountState = "reconnecting"
	StreamStateDown         StreamAccountState = "down"
	StreamStateClosed       StreamAccountState = "closed"
	StreamStateUnavailable  StreamAccountState = "unavailable"
)

// SnapshotReason is why a snapshot was sent (`subscribe`, `upstream_reconnected`, `client_requested`, `access_changed`): a value of a
// later version of the API is kept as it is.
type SnapshotReason string

// The reasons this version knows.
const (
	SnapshotSubscribe           SnapshotReason = "subscribe"
	SnapshotUpstreamReconnected SnapshotReason = "upstream_reconnected"
	SnapshotClientRequested     SnapshotReason = "client_requested"
	SnapshotAccessChanged       SnapshotReason = "access_changed"
)

// StreamOrigin says where a quote, order or position came from: a broker account, or a market data source (`Source`).
type StreamOrigin struct {
	ConnectionAccountID string      `json:"connection_account_id,omitempty"`
	Mode                TradingMode `json:"mode,omitempty"`
	BrokerSlug          string      `json:"broker_slug,omitempty"`
	PlatformBrokerSlug  string      `json:"platform_broker_slug,omitempty"`
	Source              string      `json:"source,omitempty"`
}

// StreamAccount is one account of a hello, in the form the gateway lists it. Channels is what it carries: a TradersPost Paper account
// has `quotes` only, a broker account that streams has `orders` and `positions` too.
type StreamAccount struct {
	ConnectionAccountID string          `json:"connection_account_id"`
	Mode                TradingMode     `json:"mode"`
	BrokerSlug          string          `json:"broker_slug"`
	PlatformBrokerSlug  string          `json:"platform_broker_slug"`
	Channels            []StreamChannel `json:"channels"`
}

// StreamHelloSource is one market data source of a hello: its id (`massive`, `traderspost`) and the channels you may take from it
// (`quotes`). It is a named feed, not an account: name its Source in StreamSubscription.Sources.
type StreamHelloSource struct {
	Source   string          `json:"source"`
	Channels []StreamChannel `json:"channels"`
}

// HelloMessage is the first message of every connection. The client subscribes after it.
type HelloMessage struct {
	streamBase
	SessionID           string          `json:"session_id"`
	ExpiresAt           time.Time       `json:"expires_at"`
	HeartbeatIntervalMs int             `json:"heartbeat_interval_ms"`
	Accounts            []StreamAccount `json:"accounts"`
	// Sources are TradersPost's own market data feeds of the market endpoint; empty on the trading endpoint. A token whose accounts
	// carry no orders and positions (a Paper account alone, or none) has the market endpoint only.
	Sources []StreamHelloSource `json:"sources"`
}

// SubscribedMessage answers a subscription: its SubscriptionID and what the gateway could not subscribe.
type SubscribedMessage struct {
	streamBase
	ID             string            `json:"id"`
	SubscriptionID string            `json:"subscription_id"`
	Channels       []StreamChannel   `json:"channels"`
	Accounts       []json.RawMessage `json:"accounts"`
	// Sources are the market data sources the subscription named, each with a `state` of `active` or `unavailable`.
	Sources         []json.RawMessage `json:"sources"`
	RejectedSymbols json.RawMessage   `json:"rejected_symbols"`
	MinIntervalMs   *int              `json:"min_interval_ms"`
}

// AckMessage is the answer to an `unsubscribe` or a `modify`.
type AckMessage struct {
	streamBase
	ID             string `json:"id"`
	SubscriptionID string `json:"subscription_id"`
}

// ReauthorizedMessage says the session was renewed (the client does it by itself).
type ReauthorizedMessage struct {
	streamBase
	ExpiresAt time.Time `json:"expires_at"`
}

// PongMessage answers the client's ping.
type PongMessage struct {
	streamBase
	ID string `json:"id"`
}

// QuoteMessage is the latest quote of a symbol. Decimals are strings.
type QuoteMessage struct {
	streamBase
	Subscriptions []string     `json:"subscriptions"`
	Source        StreamOrigin `json:"source"`
	Data          Quote        `json:"data"`
}

// OrderEvent is what happened to an order (`created`, `updated`, `partially_filled`, `filled`, `canceled`, `rejected`, `expired`,
// `replaced`): a value of a later version of the API is kept as it is.
type OrderEvent string

// The events this version knows.
const (
	OrderEventCreated         OrderEvent = "created"
	OrderEventUpdated         OrderEvent = "updated"
	OrderEventPartiallyFilled OrderEvent = "partially_filled"
	OrderEventFilled          OrderEvent = "filled"
	OrderEventCanceled        OrderEvent = "canceled"
	OrderEventRejected        OrderEvent = "rejected"
	OrderEventExpired         OrderEvent = "expired"
	OrderEventReplaced        OrderEvent = "replaced"
)

// StreamFill is the fill that caused an order change.
type StreamFill struct {
	// ExecutionID is the broker's id of the execution, when it gives one.
	ExecutionID string `json:"execution_id,omitempty"`
	// Quantity is how much this fill filled.
	Quantity string `json:"quantity"`
	// Price is the price of this fill.
	Price string `json:"price"`
}

// PositionChange is a change to one position, as the trading stream sends it: not a full Position. A position that was closed has Closed
// set and a zero Quantity. AverageEntryPrice is nil when the broker does not report it.
type PositionChange struct {
	Symbol            string       `json:"symbol"`
	AssetClass        string       `json:"asset_class,omitempty"`
	Side              PositionSide `json:"side"`
	Quantity          string       `json:"quantity"`
	Closed            bool         `json:"closed"`
	AverageEntryPrice *string      `json:"average_entry_price"`
}

// OrderMessage is the complete order after a change: Event says what happened, Data is the order and Fill the fill that caused a
// (partial) fill. The account is on the message itself (StreamOrigin).
type OrderMessage struct {
	streamBase
	StreamOrigin
	Subscriptions []string      `json:"subscriptions"`
	Stream        StreamChannel `json:"stream"`
	Seq           int64         `json:"seq"`
	Event         OrderEvent    `json:"event"`
	Data          Order         `json:"data"`
	Fill          *StreamFill   `json:"fill,omitempty"`
}

// PositionMessage is a change to one position (a PositionChange, not a full Position). The account is on the message itself (StreamOrigin).
type PositionMessage struct {
	streamBase
	StreamOrigin
	Subscriptions []string       `json:"subscriptions"`
	Stream        StreamChannel  `json:"stream"`
	Seq           int64          `json:"seq"`
	Data          PositionChange `json:"data"`
}

// SnapshotMessage is the full state of the orders or positions stream of one account (the first message of each, and after a gap): replace
// what you hold with it. A large state is cut into Parts chunks that share one Seq. Orders is filled for the `orders` stream and
// Positions (full positions, with their profit and loss) for the `positions` stream.
type SnapshotMessage struct {
	streamBase
	StreamOrigin
	SubscriptionID string         `json:"subscription_id"`
	Stream         StreamChannel  `json:"stream"`
	Seq            int64          `json:"seq"`
	AsOf           time.Time      `json:"as_of"`
	Reason         SnapshotReason `json:"reason"`
	Part           int            `json:"part"`
	Parts          int            `json:"parts"`
	Orders         []Order        `json:"-"`
	Positions      []Position     `json:"-"`
}

// AccountStatusMessage says a broker connection of the stream is down, reconnecting or back.
type AccountStatusMessage struct {
	streamBase
	StreamOrigin
	Channel StreamChannel      `json:"channel"`
	State   StreamAccountState `json:"state"`
	Reason  string             `json:"reason"`
	Since   time.Time          `json:"since"`
}

// SourceStatusMessage says a market data feed is down, reconnecting or back.
type SourceStatusMessage struct {
	streamBase
	Source  string             `json:"source"`
	Channel StreamChannel      `json:"channel"`
	State   StreamAccountState `json:"state"`
	Reason  string             `json:"reason"`
	Since   time.Time          `json:"since"`
}

// AccessChangedMessage says the accounts the credential may stream changed. Compare GrantVersion for equality only.
type AccessChangedMessage struct {
	streamBase
	Added        []json.RawMessage `json:"added"`
	Removed      []json.RawMessage `json:"removed"`
	GrantVersion int64             `json:"grant_version"`
}

// ErrorMessage answers a command the gateway refused; the stream stays open.
type ErrorMessage struct {
	streamBase
	ID      string            `json:"id"`
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Errors  []json.RawMessage `json:"errors"`
}

// GoodbyeMessage precedes a close by the gateway. The client waits ReconnectAfterMs (with jitter) before it connects again.
type GoodbyeMessage struct {
	streamBase
	Reason           string `json:"reason"`
	ReconnectAfterMs int    `json:"reconnect_after_ms"`
}

// UnknownMessage is a message of a type this version does not know (or one it could not decode): it never ends a stream.
type UnknownMessage struct {
	streamBase
}

// StreamReason says why a connection of a Stream ended, or why the Stream did. A value of a later version of the SDK is kept as it is.
type StreamReason string

// The reasons this version knows.
const (
	// The connection could not be made or was lost: the network failed, the handshake was refused (HTTPStatus of StreamEndError), the
	// gateway sent nothing for too long, or said no hello. The stream reconnects.
	StreamReasonConnectionFailed StreamReason = "connection_failed"
	StreamReasonConnectionLost   StreamReason = "connection_lost"
	StreamReasonHandshakeRefused StreamReason = "handshake_refused"
	StreamReasonNoHello          StreamReason = "no_hello"
	StreamReasonSilent           StreamReason = "silent"
	// The session could not be opened (the error is the *Error of the call). Fatal for an authentication, permission, validation or
	// not-found error; the others are retried.
	StreamReasonSessionFailed StreamReason = "session_failed"
	// Closes by the gateway, by close code: 1000 or 1001 (server_closed), 4401 (session_ended), 4408 (ticket_used), 4429 (rate_limited),
	// 4500 (server_error), 4503 (restart: a deploy, the goodbye says when to return), 4509 (slow_consumer). The stream reconnects.
	StreamReasonServerClosed StreamReason = "server_closed"
	StreamReasonSessionEnded StreamReason = "session_ended"
	StreamReasonTicketUsed   StreamReason = "ticket_used"
	StreamReasonRateLimited  StreamReason = "rate_limited"
	StreamReasonServerError  StreamReason = "server_error"
	StreamReasonRestart      StreamReason = "restart"
	StreamReasonSlowConsumer StreamReason = "slow_consumer"
	// Reasons the stream ends for: 4403 or HTTP 401/403 (access_removed), 4400 (protocol_error), 4410 (idle), 4409 (replaced, unless
	// StreamReconnectWhenReplaced), a token without the scope of the endpoint (no_scope), an unusable gateway address (invalid_gateway_url).
	StreamReasonAccessRemoved  StreamReason = "access_removed"
	StreamReasonProtocolError  StreamReason = "protocol_error"
	StreamReasonIdle           StreamReason = "idle"
	StreamReasonReplaced       StreamReason = "replaced"
	StreamReasonNoScope        StreamReason = "no_scope"
	StreamReasonInvalidGateway StreamReason = "invalid_gateway_url"
	StreamReasonInvalidTimings StreamReason = "invalid_timings"
	// A subscription of WithStreamSubscription asks for quotes and names no symbol.
	StreamReasonInvalidSubscription StreamReason = "invalid_subscription"
	// The gateway refused the only subscription there was (ErrStreamSubscriptionRefused).
	StreamReasonSubscriptionRefused StreamReason = "subscription_refused"
	// The caller ended the stream: Close (closed) or the end of the context (cancelled).
	StreamReasonClosed    StreamReason = "closed"
	StreamReasonCancelled StreamReason = "cancelled"
)

// StreamEndError is the typed cause of a connection that ended: what the stream could say about it without the text of the WebSocket
// library. Its message names the reason and the close code or HTTP status; Unwrap is the library's error, for a log.
type StreamEndError struct {
	// Reason is why the connection ended.
	Reason StreamReason
	// Code is the WebSocket close code the gateway sent, 0 when there was none.
	Code int
	// HTTPStatus is the status of a refused handshake, 0 when the handshake was not answered.
	HTTPStatus int

	cause error
}

func (e *StreamEndError) Error() string {
	text := "traderspost: the stream connection ended: " + string(e.Reason)
	switch {
	case e.Code != 0:
		text += " (close code " + strconv.Itoa(e.Code) + ")"
	case e.HTTPStatus != 0:
		text += " (HTTP " + strconv.Itoa(e.HTTPStatus) + ")"
	}
	return text
}

// Unwrap is the error of the WebSocket library, nil when there was none.
func (e *StreamEndError) Unwrap() error { return e.cause }

// The messages below are made by the client, not the gateway: the state of the Stream. Their Raw is nil.

// ConnectingMessage says the stream is about to open a connection: Attempt is 1 for the first and counts up while connections fail.
type ConnectingMessage struct {
	Attempt int
}

// StreamType is "connecting".
func (*ConnectingMessage) StreamType() string { return "connecting" }

// Raw is nil: the client made this message.
func (*ConnectingMessage) Raw() json.RawMessage { return nil }

// ConnectedMessage follows the HelloMessage of a connection: the socket is up and the subscriptions are being sent. Reconnected is false
// for the first connection of the stream and true after that, which is the cue to replace what you hold with the next snapshots.
type ConnectedMessage struct {
	Endpoint    StreamEndpoint
	SessionID   string
	Reconnected bool
}

// StreamType is "connected".
func (*ConnectedMessage) StreamType() string { return "connected" }

// Raw is nil: the client made this message.
func (*ConnectedMessage) Raw() json.RawMessage { return nil }

// ReconnectingMessage says a connection ended and the client connects again after Wait, as attempt Attempt (1 for the first). Reason says
// why and Code is the close code of the gateway (0 for none). Err is a *StreamEndError (or the *Error of a failed session call; after a 401 handshake it matches ErrAuthentication).
// Resubscription is automatic.
type ReconnectingMessage struct {
	Attempt int
	Wait    time.Duration
	Reason  StreamReason
	Code    int
	Err     error
}

// StreamType is "reconnecting".
func (*ReconnectingMessage) StreamType() string { return "reconnecting" }

// Raw is nil: the client made this message.
func (*ReconnectingMessage) Raw() json.RawMessage { return nil }

// EndedMessage is the last message of a stream: it ended for Reason and will not reconnect. Err is the error Messages yields after it
// (nil for Close). To run again, make a new Stream with NewStream: an ended Stream cannot be started again.
type EndedMessage struct {
	Reason StreamReason
	Err    error
}

// StreamType is "ended".
func (*EndedMessage) StreamType() string { return "ended" }

// Raw is nil: the client made this message.
func (*EndedMessage) Raw() json.RawMessage { return nil }

// decodeStreamMessage reads one frame. A frame it cannot read, or of a type it does not know, is an *UnknownMessage.
//
// The gateway writes the type first, so the type is read from the start of the frame and the frame is parsed once, into its message. A
// frame that does not start with its type (or that fails to parse as that message) takes the slow path, which parses the head first;
// both give the same message.
func decodeStreamMessage(frame []byte) StreamMessage {
	if typ := typeAtStart(frame); typ != "" {
		if message := decodeAs(typ, frame); message != nil {
			return message
		}
	}
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(frame, &head); err != nil {
		return &UnknownMessage{streamBase{Type: "undecodable", raw: append(json.RawMessage(nil), frame...)}}
	}
	if message := decodeAs(head.Type, frame); message != nil {
		return message
	}
	return &UnknownMessage{streamBase{Type: head.Type, raw: append(json.RawMessage(nil), frame...)}}
}

var typePrefix = []byte(`{"type":"`)

// typeAtStart is the type of a frame that starts {"type":"x" (no escape in x), "" for any other frame.
func typeAtStart(frame []byte) string {
	if !bytes.HasPrefix(frame, typePrefix) {
		return ""
	}
	rest := frame[len(typePrefix):]
	end := bytes.IndexByte(rest, '"')
	if end < 0 || bytes.IndexByte(rest[:end], '\\') >= 0 {
		return ""
	}
	return string(rest[:end])
}

// decodeAs reads a frame as the message of its type, nil when the type is not one the client knows or the frame is not that message.
func decodeAs(typ string, frame []byte) StreamMessage {
	var message StreamMessage
	switch typ {
	case "hello":
		message = &HelloMessage{}
	case "subscribed":
		message = &SubscribedMessage{}
	case "unsubscribed", "modified":
		message = &AckMessage{}
	case "reauthorized":
		message = &ReauthorizedMessage{}
	case "pong":
		message = &PongMessage{}
	case "quote":
		message = &QuoteMessage{}
	case "order":
		message = &OrderMessage{}
	case "position":
		message = &PositionMessage{}
	case "snapshot":
		return decodeSnapshot(frame)
	case "account.status":
		message = &AccountStatusMessage{}
	case "source.status":
		message = &SourceStatusMessage{}
	case "access.changed":
		message = &AccessChangedMessage{}
	case "error":
		message = &ErrorMessage{}
	case "goodbye":
		message = &GoodbyeMessage{}
	default:
		return nil
	}
	read := frame
	if typ == "hello" || typ == "reauthorized" {
		read = withoutUnreadableExpiry(frame)
	}
	if err := json.Unmarshal(read, message); err != nil {
		return nil
	}
	message.(rawSetter).setRaw(frame)
	return message
}

// withoutUnreadableExpiry leaves out an expires_at that is not a time, so the rest of the message is still read.
func withoutUnreadableExpiry(frame []byte) []byte {
	var fields map[string]json.RawMessage
	var at time.Time
	if json.Unmarshal(frame, &fields) != nil || fields["expires_at"] == nil || json.Unmarshal(fields["expires_at"], &at) == nil {
		return frame
	}
	delete(fields, "expires_at")
	read, err := json.Marshal(fields)
	if err != nil {
		return frame
	}
	return read
}

// decodeSnapshot reads a snapshot in one pass over its items: the envelope with its data kept as one span, then the span as the orders or
// the positions. A snapshot whose items are not what the API documents is nil (an *UnknownMessage for the caller).
func decodeSnapshot(frame []byte) StreamMessage {
	var envelope struct {
		SnapshotMessage
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(frame, &envelope) != nil {
		return nil
	}
	snapshot := envelope.SnapshotMessage
	if len(envelope.Data) == 0 {
		snapshot.setRaw(frame)
		return &snapshot
	}
	switch snapshot.Stream {
	case StreamChannelOrders:
		if json.Unmarshal(envelope.Data, &snapshot.Orders) != nil {
			return nil
		}
	case StreamChannelPositions:
		if json.Unmarshal(envelope.Data, &snapshot.Positions) != nil {
			return nil
		}
	}
	snapshot.setRaw(frame)
	return &snapshot
}
