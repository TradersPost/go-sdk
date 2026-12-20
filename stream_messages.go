package traderspost

import (
	"encoding/json"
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

// StreamAccount is one account of a hello, in the form the gateway lists it.
type StreamAccount struct {
	ConnectionAccountID string          `json:"connection_account_id"`
	Mode                TradingMode     `json:"mode"`
	BrokerSlug          string          `json:"broker_slug"`
	PlatformBrokerSlug  string          `json:"platform_broker_slug"`
	Channels            []StreamChannel `json:"channels"`
}

// HelloMessage is the first message of every connection. The client subscribes after it.
type HelloMessage struct {
	streamBase
	SessionID           string          `json:"session_id"`
	ExpiresAt           time.Time       `json:"expires_at"`
	HeartbeatIntervalMs int             `json:"heartbeat_interval_ms"`
	Accounts            []StreamAccount `json:"accounts"`
}

// SubscribedMessage answers a subscription: its SubscriptionID and what the gateway could not subscribe.
type SubscribedMessage struct {
	streamBase
	ID              string            `json:"id"`
	SubscriptionID  string            `json:"subscription_id"`
	Channels        []StreamChannel   `json:"channels"`
	Accounts        []json.RawMessage `json:"accounts"`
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

// StreamPosition is a change to one position, as the trading stream sends it. The quantity of a short is negative.
type StreamPosition struct {
	Symbol            string  `json:"symbol"`
	AssetClass        string  `json:"asset_class"`
	Side              string  `json:"side"`
	Quantity          string  `json:"quantity"`
	Closed            bool    `json:"closed"`
	AverageEntryPrice *string `json:"average_entry_price"`
}

// OrderMessage is the complete order after a change.
type OrderMessage struct {
	streamBase
	Subscriptions []string     `json:"subscriptions"`
	Seq           int64        `json:"seq"`
	Source        StreamOrigin `json:"source"`
	Data          Order        `json:"data"`
}

// PositionMessage is a change to one position.
type PositionMessage struct {
	streamBase
	Subscriptions []string       `json:"subscriptions"`
	Seq           int64          `json:"seq"`
	Source        StreamOrigin   `json:"source"`
	Data          StreamPosition `json:"data"`
}

// SnapshotMessage is the full state of the orders or positions stream of one account (the first message of each, and after a gap): replace
// what you hold with it. A large state is cut into Parts chunks that share one Seq. Orders is filled for the `orders` stream and
// Positions for the `positions` stream.
type SnapshotMessage struct {
	streamBase
	SubscriptionID string           `json:"subscription_id"`
	Source         StreamOrigin     `json:"-"`
	Stream         StreamChannel    `json:"stream"`
	Seq            int64            `json:"seq"`
	AsOf           time.Time        `json:"as_of"`
	Reason         SnapshotReason   `json:"reason"`
	Part           int              `json:"part"`
	Parts          int              `json:"parts"`
	Orders         []Order          `json:"-"`
	Positions      []StreamPosition `json:"-"`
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

// ReconnectingMessage is made by the client, not the gateway: the connection ended with Err (nil after a clean close) and the client
// connects again after Wait, as attempt Attempt (1 for the first). Resubscription is automatic.
type ReconnectingMessage struct {
	Attempt int
	Wait    time.Duration
	Err     error
}

// StreamType is "reconnecting".
func (*ReconnectingMessage) StreamType() string { return "reconnecting" }

// Raw is nil: the client made this message.
func (*ReconnectingMessage) Raw() json.RawMessage { return nil }

// decodeStreamMessage reads one frame. A frame it cannot read, or of a type it does not know, is an *UnknownMessage.
func decodeStreamMessage(frame []byte) StreamMessage {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(frame, &head); err != nil {
		return &UnknownMessage{streamBase{Type: "undecodable", raw: append(json.RawMessage(nil), frame...)}}
	}
	var message StreamMessage
	switch head.Type {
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
		return &UnknownMessage{streamBase{Type: head.Type, raw: append(json.RawMessage(nil), frame...)}}
	}
	if err := json.Unmarshal(frame, message); err != nil {
		return &UnknownMessage{streamBase{Type: head.Type, raw: append(json.RawMessage(nil), frame...)}}
	}
	message.(rawSetter).setRaw(frame)
	return message
}

func decodeSnapshot(frame []byte) StreamMessage {
	unknown := func() StreamMessage {
		return &UnknownMessage{streamBase{Type: "snapshot", raw: append(json.RawMessage(nil), frame...)}}
	}
	snapshot := &SnapshotMessage{}
	var wire struct {
		Data []json.RawMessage `json:"data"`
		StreamOrigin
	}
	if json.Unmarshal(frame, snapshot) != nil || json.Unmarshal(frame, &wire) != nil {
		return unknown()
	}
	snapshot.Source = wire.StreamOrigin
	for _, item := range wire.Data {
		switch snapshot.Stream {
		case StreamChannelOrders:
			var order Order
			if json.Unmarshal(item, &order) != nil {
				return unknown()
			}
			snapshot.Orders = append(snapshot.Orders, order)
		case StreamChannelPositions:
			var position StreamPosition
			if json.Unmarshal(item, &position) != nil {
				return unknown()
			}
			snapshot.Positions = append(snapshot.Positions, position)
		}
	}
	snapshot.setRaw(frame)
	return snapshot
}
