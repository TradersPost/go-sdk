package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// StreamEndpoint is one of the two WebSocket endpoints of the streaming API: quotes on the market endpoint, orders and positions on the
// trading endpoint. A Stream holds one socket on one endpoint; run one Stream for each endpoint you use, they are independent.
type StreamEndpoint string

// The endpoints.
const (
	MarketStream  StreamEndpoint = "market"
	TradingStream StreamEndpoint = "trading"
)

// Close codes of the gateway.
const (
	closeProtocolError  websocket.StatusCode = 4400
	closeAccessRemoved  websocket.StatusCode = 4403
	closeReplaced       websocket.StatusCode = 4409
	closeIdle           websocket.StatusCode = 4410
	streamHelloDeadline                      = 10 * time.Second
	// minRenewWait is the least wait before a session is renewed.
	minRenewWait = 10 * time.Second
)

var (
	// ErrStreamProtocol is a close with 4400: the client sent something the gateway refused. Fix the client; it is not retried.
	ErrStreamProtocol = errors.New("traderspost: the stream was closed for a protocol error (4400)")
	// ErrStreamAccessRemoved is a close with 4403: the ticket or the access was refused. It is not retried.
	ErrStreamAccessRemoved = errors.New("traderspost: the stream was closed because access was removed or refused (4403)")
	// ErrStreamReplaced is a close with 4409: another connection of the same session replaced this one. It is not retried unless
	// StreamReconnectWhenReplaced is set.
	ErrStreamReplaced = errors.New("traderspost: the stream was replaced by another connection (4409)")
	// ErrStreamIdle is a close with 4410: nothing was subscribed or the socket was silent too long. A stream that still has a
	// subscription reconnects (it is the Err of the ReconnectingMessage); one without ends with it, and a new Stream is needed
	// when there is something to watch.
	ErrStreamIdle = errors.New("traderspost: the stream was closed as idle (4410)")
	// ErrStreamEndpointUnavailable means the session has no endpoint of this kind. For the market endpoint the token lacks `stream:market`.
	// For the trading endpoint the token lacks `stream:trading` or none of its accounts carries orders and positions (TradersPost Paper
	// carries quotes only; a broker's own paper account streams orders): poll orders and positions over REST, or connect a broker account
	// that streams. It is not retried.
	ErrStreamEndpointUnavailable = errors.New("traderspost: the session has no endpoint for this stream: the token lacks its stream scope, or (trading) none of its accounts carries orders and positions; poll REST instead")
	// ErrStreamGatewayURL is a gateway address that is not a ws, wss, http or https address without a user, query or fragment.
	ErrStreamGatewayURL = errors.New("traderspost: the gateway URL is not a ws, wss, http or https address without a user, query or fragment")
	// ErrStreamStarted is returned by a second call of Messages: a Stream is read once. A stream that has ended cannot be restarted either:
	// make a new one with NewStream (a Stream holds one run of one socket, so a new one is the restart).
	ErrStreamStarted = errors.New("traderspost: the stream was started already")
)

// ErrStreamSubscriptionRefused ends a stream whose subscription the gateway refused while no other was accepted or waiting for its
// answer: the stream would deliver nothing. errors.As finds the *StreamSubscriptionRefusedError that says which.
var ErrStreamSubscriptionRefused = errors.New("traderspost: the stream has no subscription: the gateway refused it")

// StreamSubscriptionRefusedError is the refusal that ended a stream.
type StreamSubscriptionRefusedError struct {
	// SubscriptionID is the ID of the refused subscription: StreamSubscription.ID, or the "s1", "s2", ... the stream gave it.
	SubscriptionID string
	// Code and Message are those of the gateway's error message.
	Code, Message string
}

// Error implements error.
func (e *StreamSubscriptionRefusedError) Error() string {
	return ErrStreamSubscriptionRefused.Error() + " (subscription " + e.SubscriptionID + ", " + e.Code + ": " + e.Message + ")"
}

// Is makes errors.Is(err, ErrStreamSubscriptionRefused) work.
func (e *StreamSubscriptionRefusedError) Is(target error) bool {
	return target == ErrStreamSubscriptionRefused
}

// StreamSessions opens streaming sessions: `client.Streaming` is one. A test passes its own.
type StreamSessions interface {
	Open(ctx context.Context, body *CreateStreamingSessionInput, _ ...CallOption) (*StreamingSession, error)
}

// StreamConn is the WebSocket of one connection (*websocket.Conn from github.com/coder/websocket is one).
type StreamConn interface {
	Read(ctx context.Context) (websocket.MessageType, []byte, error)
	Write(ctx context.Context, typ websocket.MessageType, p []byte) error
	CloseNow() error
}

// StreamDialer opens the WebSocket. The default is websocket.Dial; a test replaces it. Its context limits the handshake only and
// ends when the dial returns.
type StreamDialer func(ctx context.Context, url string, options *websocket.DialOptions) (StreamConn, *http.Response, error)

// StreamClock is time for a Stream: the current time and a timer. A test replaces it to run without waiting.
type StreamClock interface {
	Now() time.Time
	// After returns a channel that receives once after d and a function that cancels the timer.
	After(d time.Duration) (<-chan time.Time, func())
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }
func (systemClock) After(d time.Duration) (<-chan time.Time, func()) {
	timer := time.NewTimer(d)
	return timer.C, func() { timer.Stop() }
}

// StreamAccountSelector names one account of a subscription, optionally with the mode to stream it in.
type StreamAccountSelector struct {
	ConnectionAccountID string
	Mode                *TradingMode
}

// StreamSubscription is what to receive. It is sent on every connection, again after every reconnect. A nil list is left out, which the
// gateway reads as no narrowing; an empty list that is not nil (a filter that matched nothing) is sent, and the gateway refuses it.
type StreamSubscription struct {
	// Channels are the channels of the endpoint: quotes on the market endpoint, orders and positions on the trading one.
	Channels []StreamChannel
	// Symbols are required for quotes (`AAPL`, `BTC-USD`, `ESZ2026`).
	Symbols []string
	// Accounts narrows the subscription to some accounts; nil is every account of the token, accounts added later included.
	Accounts []StreamAccountSelector
	// Sources are TradersPost's own market data feeds (`massive`, `traderspost`; the ones HelloMessage.Sources lists) to take quotes from,
	// on the market endpoint. They are named feeds, not accounts: naming only Sources leaves Accounts empty. A TradersPost Paper account
	// does not need them, its quotes arrive for "all accounts" or when it is named in Accounts.
	Sources []string
	// AssetClasses narrows orders and positions.
	AssetClasses []AssetClass
	// Events narrows orders to some order events.
	Events []string
	// ID names the subscription for Unsubscribe; empty is "s1", "s2", ... in the order the stream saw them. Use at most 64 characters.
	ID string
	// MinInterval is the most often a quote of one symbol is sent (0 is every quote; whole milliseconds, at most one minute).
	MinInterval time.Duration
}

// clone is a copy that shares no list with s, so that what the caller changes afterwards is not subscribed.
func (s StreamSubscription) clone() StreamSubscription {
	s.Channels, s.Symbols, s.Sources = slices.Clone(s.Channels), slices.Clone(s.Symbols), slices.Clone(s.Sources)
	s.AssetClasses, s.Events, s.Accounts = slices.Clone(s.AssetClasses), slices.Clone(s.Events), slices.Clone(s.Accounts)
	for i, account := range s.Accounts {
		// The gateway matches ids in lower case, the REST calls take either.
		s.Accounts[i].ConnectionAccountID = strings.ToLower(account.ConnectionAccountID)
		if account.Mode != nil {
			mode := *account.Mode
			s.Accounts[i].Mode = &mode
		}
	}
	return s
}

// QuoteSubscription is a subscription to the quotes of symbols, for the market endpoint.
func QuoteSubscription(symbols ...string) StreamSubscription {
	return StreamSubscription{Channels: []StreamChannel{StreamChannelQuotes}, Symbols: slices.Clone(symbols)}
}

// TradingSubscription is a subscription to the orders and positions of every account, for the trading endpoint.
func TradingSubscription() StreamSubscription {
	return StreamSubscription{Channels: []StreamChannel{StreamChannelOrders, StreamChannelPositions}}
}

// quotesWithoutSymbols says whether the subscription asks for quotes and names no symbol. The gateway refuses one, sources or not.
func (s StreamSubscription) quotesWithoutSymbols() bool {
	return slices.Contains(s.Channels, StreamChannelQuotes) && len(s.Symbols) == 0
}

func (s StreamSubscription) command(id string) map[string]any {
	command := map[string]any{"op": "subscribe", "id": id, "channels": s.Channels}
	if s.Symbols != nil {
		command["symbols"] = s.Symbols
	}
	if s.Accounts != nil {
		accounts := make([]any, 0, len(s.Accounts))
		for _, account := range s.Accounts {
			if account.Mode == nil {
				accounts = append(accounts, account.ConnectionAccountID)
			} else {
				accounts = append(accounts, map[string]any{"connection_account_id": account.ConnectionAccountID, "mode": *account.Mode})
			}
		}
		command["accounts"] = accounts
	}
	if s.Sources != nil {
		command["sources"] = s.Sources
	}
	if s.AssetClasses != nil {
		command["asset_classes"] = s.AssetClasses
	}
	if s.Events != nil {
		command["events"] = s.Events
	}
	if s.MinInterval > 0 {
		command["min_interval_ms"] = s.MinInterval.Milliseconds()
	}
	return command
}

type streamSettings struct {
	subscriptions     []StreamSubscription
	dialer            StreamDialer
	clock             StreamClock
	httpClient        *http.Client
	pingEvery         time.Duration
	deadAfter         time.Duration
	renewLead         time.Duration
	queueSize         int
	reconnectReplaced bool
	gatewayURL        string
	maxBackoff        time.Duration
	jitter            func() float64
}

// StreamOption configures NewStream.
type StreamOption func(*streamSettings)

// WithStreamSubscription subscribes on every connection (after hello). It can be given several times.
func WithStreamSubscription(subscription StreamSubscription) StreamOption {
	subscription = subscription.clone()
	return func(s *streamSettings) { s.subscriptions = append(s.subscriptions, subscription) }
}

// WithStreamQueueSize bounds the messages waiting for the consumer (1024 by default). When it is full the oldest quote waiting is dropped
// for the new message (quotes are conflated: the latest replaces the last); if no quote is waiting, the connection stops reading
// until the consumer takes a message, which is TCP backpressure on the gateway. Orders, positions and snapshots are never dropped.
func WithStreamQueueSize(n int) StreamOption {
	return func(s *streamSettings) { s.queueSize = max(n, 1) }
}

// StreamReconnectWhenReplaced makes a close with 4409 (another connection replaced this one) a reason to reconnect. By default it ends the
// stream with ErrStreamReplaced, because two clients that keep replacing each other never settle.
func StreamReconnectWhenReplaced() StreamOption {
	return func(s *streamSettings) { s.reconnectReplaced = true }
}

// WithStreamGatewayURL connects the stream to this gateway instead of the host the session names: `wss://relay.internal:8443`. The scheme and the host (and port) are
// replaced, and the path of the gateway, if it has one (`https://proxy.example/tp`), is a prefix of the session's path (/stream/market or
// /stream/trading), as the path of the base URL is for the REST calls; so one address serves both endpoints. The session itself still comes from the API. No environment variable is read for it, so a
// stray one cannot send a ticket to another host; leave it out unless you must, because the session's address is the one that can move. An address that is not
// such an address makes Messages yield ErrStreamGatewayURL.
func WithStreamGatewayURL(gatewayURL string) StreamOption {
	return func(s *streamSettings) { s.gatewayURL = gatewayURL }
}

// WithStreamHTTPClient sets the HTTP client of the WebSocket handshake (for a proxy or TLS settings, such as a private certificate
// authority: the Transport of the client you give to WithHTTPClient for the REST calls works here too). Its Transport must speak
// HTTP/1.1 for the upgrade, which http.Transport does for a WebSocket request.
func WithStreamHTTPClient(client *http.Client) StreamOption {
	return func(s *streamSettings) { s.httpClient = client }
}

// WithStreamDialer replaces how the WebSocket is opened.
func WithStreamDialer(dialer StreamDialer) StreamOption {
	return func(s *streamSettings) { s.dialer = dialer }
}

// WithStreamClock replaces the clock of the heartbeat, the renewal and the back-off.
func WithStreamClock(clock StreamClock) StreamOption {
	return func(s *streamSettings) { s.clock = clock }
}

// WithStreamTimings sets the ping interval (20 s by default), the silence after which a connection is dead (60 s) and how long before
// the session ends it is renewed (3 minutes). A ping interval or silence limit of zero or less makes Messages yield ErrInvalidArgument.
func WithStreamTimings(pingEvery, deadAfter, renewLead time.Duration) StreamOption {
	return func(s *streamSettings) {
		s.pingEvery, s.deadAfter, s.renewLead = pingEvery, deadAfter, renewLead
	}
}

// WithStreamJitter replaces the random number in [0, 1) that spreads the back-off.
func WithStreamJitter(jitter func() float64) StreamOption {
	return func(s *streamSettings) { s.jitter = jitter }
}

// Stream is one socket on one endpoint, kept connected: it opens a new session for every connection (a ticket works once), waits for
// hello, subscribes, pings, renews the session before it ends and reconnects with a back-off, resubscribing each time.
type Stream struct {
	access   streamAccess
	sessions StreamSessions
	endpoint StreamEndpoint
	cfg      streamSettings

	mu            sync.Mutex
	subs          []*streamSub
	wake          chan struct{}
	started       atomic.Bool
	closed        atomic.Bool
	cancel        context.CancelFunc
	queue         *streamQueue
	nextID        atomic.Int64
	everConnected atomic.Bool
	gateway       *url.URL // the origin to connect to instead of the session's host, nil for the session's own
	badURL        bool     // the gateway address was refused
	badTimings    bool     // the ping interval or the silence limit was refused
	badQuotes     bool     // a subscription of the options names nothing to quote
}

// streamSub is a subscription of the stream and whether it was withdrawn.
type streamSub struct {
	id      string
	sub     StreamSubscription
	removed bool
	// sent says that some connection was sent it.
	sent bool
}

// NewStream makes a stream of one endpoint. `sessions` is `client.Streaming`. Nothing connects until Messages is ranged over.
func NewStream(sessions StreamSessions, endpoint StreamEndpoint, options ...StreamOption) *Stream {
	cfg := streamSettings{
		dialer:     dialWebSocket,
		clock:      systemClock{},
		pingEvery:  20 * time.Second,
		deadAfter:  60 * time.Second,
		renewLead:  3 * time.Minute,
		queueSize:  1024,
		maxBackoff: 30 * time.Second,
		jitter:     rand.Float64,
	}
	for _, option := range options {
		option(&cfg)
	}
	if defaults, ok := sessions.(streamDefaults); ok {
		if strings.TrimSpace(cfg.gatewayURL) == "" {
			cfg.gatewayURL = defaults.gatewayURL()
		}
		if cfg.httpClient == nil {
			cfg.httpClient = defaults.socketClient()
		}
	}
	// The handshake follows no redirect, whatever client it was given: the next address would be sent the ticket.
	socket := http.Client{}
	if cfg.httpClient != nil {
		socket = *cfg.httpClient
	}
	socket.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	cfg.httpClient = &socket
	stream := &Stream{sessions: sessions, endpoint: endpoint, cfg: cfg, wake: make(chan struct{}, 1)}
	for _, subscription := range cfg.subscriptions {
		if subscription.quotesWithoutSymbols() {
			stream.badQuotes = true
			continue
		}
		stream.add(subscription)
	}
	stream.badTimings = cfg.pingEvery <= 0 || cfg.deadAfter <= 0
	gateway := strings.TrimSpace(cfg.gatewayURL)
	if gateway != "" {
		parsed, err := url.Parse(gateway)
		if err != nil || !parsed.IsAbs() || parsed.Hostname() == "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.User != nil ||
			(parsed.Scheme != "ws" && parsed.Scheme != "wss" && parsed.Scheme != "http" && parsed.Scheme != "https") {
			stream.badURL = true
		} else {
			parsed.Path = strings.TrimRight(parsed.Path, "/")
			parsed.RawPath = ""
			stream.gateway = parsed
		}
	}
	return stream
}

// add records a subscription under its ID, or the next "s<n>", and answers the ID.
func (s *Stream) add(subscription StreamSubscription) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := subscription.ID
	if id == "" {
		id = "s" + strconv.FormatInt(s.nextID.Add(1), 10)
	}
	subscription.ID = id
	s.subs = append(s.subs, &streamSub{id: id, sub: subscription.clone()})
	return id
}

// gatewayURL is the address to connect to: the one the session names, or the same path on the configured gateway.
func (s *Stream) gatewayURL(sessionURL string) string {
	if s.gateway == nil {
		return sessionURL
	}
	parsed, err := url.Parse(sessionURL)
	if err != nil {
		return sessionURL
	}
	// The gateway's path is a prefix of the session's, as the path of the base URL is for the REST calls: a gateway at /tp reaches /tp/stream/market.
	parsed.Scheme, parsed.Host = s.gateway.Scheme, s.gateway.Host
	parsed.Path = s.gateway.Path + "/" + strings.TrimLeft(parsed.Path, "/")
	parsed.RawPath = ""
	return parsed.String()
}

func dialWebSocket(ctx context.Context, url string, options *websocket.DialOptions) (StreamConn, *http.Response, error) {
	conn, response, err := websocket.Dial(ctx, url, options)
	if err != nil {
		return nil, response, err
	}
	return conn, response, nil
}

// Subscribe adds a subscription: it is sent now when the stream is connected, and after every reconnect. It answers the ID of the
// subscription (StreamSubscription.ID, or "s1", "s2", ... when that was empty), which Unsubscribe takes. Quotes without symbols
// are refused: nothing is added and the answer is "".
func (s *Stream) Subscribe(subscription StreamSubscription) string {
	if subscription.quotesWithoutSymbols() {
		return ""
	}
	id := s.add(subscription)
	s.poke()
	return id
}

// Unsubscribe withdraws a subscription by the ID Subscribe answered (or the one you set): the gateway is told now when the stream is
// connected, and the subscription is not sent again after a reconnect. It answers false for an ID the stream does not know or that
// was withdrawn already. The gateway acknowledges with an *AckMessage.
func (s *Stream) Unsubscribe(id string) bool {
	s.mu.Lock()
	found := false
	for _, entry := range s.subs {
		if entry.id == id && !entry.removed {
			entry.removed, found = true, true
		}
	}
	s.mu.Unlock()
	if found {
		s.poke()
	}
	return found
}

func (s *Stream) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Close ends the stream: Messages stops (without an error), the socket is closed, a wait for a reconnect ends and nothing is left running.
// It is safe to call more than once and from any goroutine.
func (s *Stream) Close() error {
	s.closed.Store(true)
	s.mu.Lock()
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

// Messages starts the stream and yields its messages in order, across reconnects, until the context ends, Close is called, or the stream
// ends for a reason a reconnect cannot fix (the error is then yielded last: ErrStreamAccessRemoved, ErrStreamProtocol, ErrStreamIdle with nothing subscribed,
// ErrStreamReplaced, an *Error of the session call such as ErrAuthentication). A connection that drops is not an error: the stream
// reconnects and yields a *ReconnectingMessage. Stopping the loop early (break) closes the stream. A Stream is read once.
func (s *Stream) Messages(ctx context.Context) iter.Seq2[StreamMessage, error] {
	return func(yield func(StreamMessage, error) bool) {
		if !s.started.CompareAndSwap(false, true) {
			yield(nil, ErrStreamStarted)
			return
		}
		ctx, cancel := context.WithCancel(ctx)
		queue := newStreamQueue(s.cfg.queueSize)
		s.mu.Lock()
		s.cancel, s.queue = cancel, queue
		s.mu.Unlock()
		if s.closed.Load() {
			cancel()
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			reason, err := s.supervise(ctx, queue)
			queue.pushFinal(&EndedMessage{Reason: reason, Err: err})
			queue.finish(err)
		}()
		defer func() {
			cancel()
			<-done
		}()
		for {
			message, err, ok := queue.pop()
			if !ok {
				if err == nil && ctx.Err() != nil && !s.closed.Load() {
					err = ctx.Err()
				}
				if err != nil {
					yield(nil, err)
				}
				return
			}
			if !yield(message, nil) {
				return
			}
		}
	}
}

// attempt is how one connection ended.
type attempt struct {
	err        error // nil after a clean close
	reason     StreamReason
	fatal      bool
	code       websocket.StatusCode
	goodbye    *GoodbyeMessage
	retryAfter time.Duration
	stayed     time.Duration
	hello      bool // the connection reached hello
	unauth     bool // the handshake was refused with a 401
}

// maxServerWait is the longest the stream waits because a server asked for it (Retry-After of a refused session or handshake, a goodbye).
const maxServerWait = time.Hour

func (s *Stream) supervise(ctx context.Context, queue *streamQueue) (StreamReason, error) {
	if s.badURL {
		return StreamReasonInvalidGateway, ErrStreamGatewayURL
	}
	if s.badTimings {
		return StreamReasonInvalidTimings, &Error{kind: ErrInvalidArgument, Message: "WithStreamTimings: the ping interval and the silence limit must be longer than zero"}
	}
	if s.badQuotes {
		return StreamReasonInvalidSubscription, &Error{kind: ErrInvalidArgument, Message: "WithStreamSubscription: a quotes subscription needs symbols"}
	}
	failures, refused := 0, 0
	for {
		if ctx.Err() != nil {
			return s.endedBy(ctx)
		}
		if !queue.push(ctx, &ConnectingMessage{Attempt: failures + 1}) {
			return s.endedBy(ctx)
		}
		result := s.connect(ctx, queue)
		if ctx.Err() != nil {
			return s.endedBy(ctx)
		}
		if result.hello {
			refused = 0
		}
		if result.unauth {
			// A 401 gets one more try with a fresh session (the ticket may have been used or expired); a second one in a row ends the stream.
			if refused++; refused >= 2 {
				return StreamReasonAccessRemoved, result.err
			}
		}
		if result.fatal {
			return result.reason, result.err
		}
		if result.stayed >= 30*time.Second {
			failures = 0
		}
		failures++
		wait := s.backoff(failures)
		switch {
		case result.goodbye != nil && result.goodbye.ReconnectAfterMs > 0:
			// What the gateway asked for, but never less than the back-off: a goodbye that asks for 1 ms cannot make a tight loop.
			// Cut to maxServerWait before it becomes a Duration, which a huge one would overflow.
			base := time.Duration(min(int64(result.goodbye.ReconnectAfterMs), maxServerWait.Milliseconds())) * time.Millisecond
			wait = max(wait, min(base+time.Duration(s.cfg.jitter()*1.5*float64(base)), maxServerWait))
		case result.retryAfter > 0:
			// The wait the server asked for, but never more than maxServerWait: a hostile Retry-After of ten years must not stall the stream.
			wait = max(wait, min(result.retryAfter, maxServerWait))
		}
		if !queue.push(ctx, &ReconnectingMessage{Attempt: failures, Wait: wait, Reason: result.reason, Code: int(result.code), Err: result.err}) {
			return s.endedBy(ctx)
		}
		if !s.sleep(ctx, wait) {
			return s.endedBy(ctx)
		}
	}
}

// endedBy is how the stream ends when the context ended: the caller's Close (no error) or the context (its error).
func (s *Stream) endedBy(ctx context.Context) (StreamReason, error) {
	if s.closed.Load() {
		return StreamReasonClosed, nil
	}
	return StreamReasonCancelled, ctx.Err()
}

func (s *Stream) backoff(failures int) time.Duration {
	wait := min(s.cfg.maxBackoff, time.Second<<min(failures-1, 5))
	return wait + time.Duration(s.cfg.jitter()*float64(time.Second))
}

// sleep waits d on the clock; it returns false when the context ended first.
func (s *Stream) sleep(ctx context.Context, d time.Duration) bool {
	timer, stop := s.cfg.clock.After(d)
	defer stop()
	select {
	case <-timer:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *Stream) ticketOf(session *StreamingSession) *StreamingEndpoint {
	if s.endpoint == MarketStream {
		return session.Endpoints.Market
	}
	return session.Endpoints.Trading
}

// fatalSessionError is true for a failure of the session call that a repeat cannot fix: every 4xx answer but 408 and 429, and a call the
// client refused. A request timeout, a rate limit, a 5xx, a lost connection and an answer that cannot be read (a proxy's page, an empty body) are waited out and tried
// again.
func fatalSessionError(err error) bool {
	var apiErr *Error
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusRequestTimeout {
		return false
	}
	return !errors.Is(err, ErrRateLimit) && !errors.Is(err, ErrServer) && !errors.Is(err, ErrConnection) && !errors.Is(err, ErrTimeout) && !errors.Is(err, ErrDecode)
}

// noToken is true for a call that failed because the TokenProvider gave no token.
func noToken(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.noToken
}

// withdrawn says whether the caller has unsubscribed it.
func (s *Stream) withdrawn(entry *streamSub) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return entry.removed
}

// forget drops the subscriptions that are over.
func (s *Stream) forget(gone map[*streamSub]bool) {
	if len(gone) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = slices.DeleteFunc(s.subs, func(entry *streamSub) bool { return gone[entry] })
}

// subscribed says whether a subscription is left that the gateway has accepted or may still accept.
func (s *Stream) subscribed(refused map[*streamSub]bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range s.subs {
		if !entry.removed && !refused[entry] {
			return true
		}
	}
	return false
}

// connect makes one connection: a new session, the handshake, hello, the subscriptions, then it serves the socket until it ends.
func (s *Stream) connect(ctx context.Context, queue *streamQueue) attempt {
	var session *StreamingSession
	var err error
	if sharer, ok := s.sessions.(sessionSharer); ok {
		session, err = sharer.openFor(ctx, s.endpoint, s.cfg.clock.Now)
	} else {
		session, err = s.sessions.Open(ctx, nil)
	}
	if err != nil {
		var apiErr *Error
		retry := time.Duration(0)
		if errors.As(err, &apiErr) {
			retry = apiErr.RetryAfter
		}
		// A TokenProvider that fails ends a stream that never connected, as it fails any first call; a reconnect waits and asks again.
		fatal := fatalSessionError(err) && !(noToken(err) && s.everConnected.Load())
		return attempt{err: err, reason: StreamReasonSessionFailed, fatal: fatal, retryAfter: retry}
	}
	endpoint := s.ticketOf(session)
	if endpoint == nil {
		return attempt{err: ErrStreamEndpointUnavailable, reason: StreamReasonNoScope, fatal: true}
	}
	options := &websocket.DialOptions{
		HTTPClient:   s.cfg.httpClient,
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + endpoint.Ticket}},
		Subprotocols: []string{session.Subprotocol},
	}
	// A gateway that never answers the upgrade would hold the stream for ever: the hello deadline starts only after the dial.
	dialing, dialed := context.WithTimeout(ctx, streamHelloDeadline)
	conn, response, err := s.cfg.dialer(dialing, s.gatewayURL(endpoint.Url), options)
	dialed()
	if err != nil {
		return handshakeFailure(response, err)
	}
	defer conn.CloseNow()
	return s.serve(ctx, conn, queue)
}

// handshakeFailure never puts the ticket in the error: it names the HTTP status only.
func handshakeFailure(response *http.Response, err error) attempt {
	if response == nil {
		return attempt{err: &StreamEndError{Reason: StreamReasonConnectionFailed, cause: err}, reason: StreamReasonConnectionFailed}
	}
	result := attempt{reason: StreamReasonHandshakeRefused, err: &StreamEndError{Reason: StreamReasonHandshakeRefused, HTTPStatus: response.StatusCode, cause: err}}
	if response.StatusCode == http.StatusTooManyRequests {
		result.reason = StreamReasonRateLimited
		result.err = &StreamEndError{Reason: StreamReasonRateLimited, HTTPStatus: response.StatusCode, cause: err}
	}
	// The wait the gateway asked for (seconds or an HTTP date) is honored in full.
	result.retryAfter = parseRetryAfter(response.Header.Get("Retry-After"), time.Now())
	if response.StatusCode == http.StatusUnauthorized {
		result.unauth, result.reason = true, StreamReasonAccessRemoved
		// Also an *Error of authentication, for who watches the reconnecting message.
		refusal := &Error{StatusCode: response.StatusCode, Header: response.Header, Message: "the stream handshake was refused", RetryAfter: result.retryAfter}
		result.err = fmt.Errorf("%w (HTTP %d): %w", ErrStreamAccessRemoved, response.StatusCode, refusal)
	} else if response.StatusCode == http.StatusForbidden {
		result.fatal, result.reason = true, StreamReasonAccessRemoved
		result.err = fmt.Errorf("%w (HTTP %d)", ErrStreamAccessRemoved, response.StatusCode)
	} else if response.StatusCode >= 400 && response.StatusCode < 500 && response.StatusCode != http.StatusRequestTimeout && response.StatusCode != http.StatusTooManyRequests {
		// A refusal that a repeat cannot fix (the address is wrong, the request is refused): it ends the stream with the reason.
		result.fatal = true
	}
	return result
}

type frame struct {
	data []byte
	err  error
}

// readFrames hands the messages of a socket to serve until the first failed read. The websocket library answers a message cut off by a lost
// connection (between two of its fragments, or right after the header of a frame) as a complete one, and only the next read fails: a message
// that is not JSON is held until that next read, and dropped when it fails without a close frame.
func readFrames(ctx context.Context, conn StreamConn, frames chan<- frame) {
	read := func() frame {
		_, data, err := conn.Read(ctx)
		return frame{data, err}
	}
	deliver := func(received frame) bool {
		select {
		case frames <- received:
			return received.err == nil
		case <-ctx.Done():
			return false
		}
	}
	for {
		received := read()
		for received.err == nil && !json.Valid(received.data) {
			next := read()
			if next.err != nil && websocket.CloseStatus(next.err) == -1 {
				received = next
				break
			}
			if !deliver(received) {
				return
			}
			received = next
		}
		if !deliver(received) {
			return
		}
	}
}

func (s *Stream) serve(ctx context.Context, conn StreamConn, queue *streamQueue) attempt {
	ctx, cancel := context.WithCancel(ctx)
	if limited, ok := conn.(interface{ SetReadLimit(int64) }); ok {
		limited.SetReadLimit(1 << 20)
	}
	started := s.cfg.clock.Now()

	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	frames := make(chan frame)
	workers.Add(1)
	go func() {
		defer workers.Done()
		readFrames(ctx, conn, frames)
	}()

	var (
		goodbye  *GoodbyeMessage
		hello    bool
		greeted  time.Time // when the connection said hello
		lastRead = started
		pings    int
		renewals = make(chan string, 1)
		renewing atomic.Bool
		// renewFailed says that the TokenProvider failed a renewal, which is tried again after the back-off.
		renewFailed    = make(chan struct{}, 1)
		renewFailures  int
		refusedEntries = map[*streamSub]bool{}
	)
	result := func(err error) attempt {
		// Counted from hello: a connection that never said it was never up, however long it took to end.
		ended := attempt{err: err, goodbye: goodbye, hello: hello}
		if hello {
			ended.stayed = s.cfg.clock.Now().Sub(greeted)
		}
		return ended
	}
	lost := func(err error) attempt {
		ended := result(&StreamEndError{Reason: StreamReasonConnectionLost, cause: err})
		ended.reason = StreamReasonConnectionLost
		return ended
	}
	send := func(command map[string]any) error {
		encoded, _ := json.Marshal(command)
		writeCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		return conn.Write(writeCtx, websocket.MessageText, encoded)
	}
	// What this connection did with each subscription: sent and answered (the gateway's ID of it).
	// An ID can be used again after it was withdrawn, so both are kept per subscription, and the answers to one ID are matched to
	// the subscribes in the order they were sent.
	serverID := map[*streamSub]string{}
	sent := map[*streamSub]bool{}
	awaiting := map[string][]*streamSub{}
	// narrowed are the subscribes that had no answer yet when access.changed took one of their accounts.
	narrowed := map[*streamSub]bool{}
	answeredBy := func(id string) *streamSub {
		waiting := awaiting[id]
		if len(waiting) == 0 {
			return nil
		}
		awaiting[id] = waiting[1:]
		return waiting[0]
	}
	// The commands the gateway counts (all but the ping) are paced; what waits for its turn is sent when pace fires, so nothing here
	// ever waits.
	var (
		allowance = commandAllowance{clock: s.cfg.clock, left: commandBurst}
		pace      <-chan time.Time
		ticket    string // the ticket of a renewal that has not been sent
		// leaving are the subscriptions that are given up once their subscribe is written (see HelloMessage below).
		leaving  map[*streamSub]bool
		stopPace = func() {}
	)
	defer func() { stopPace() }()
	allowed := func() bool {
		wait, ok := allowance.take()
		if ok {
			return true
		}
		if pace == nil {
			pace, stopPace = s.cfg.clock.After(wait)
		}
		return false
	}
	flush := func() error {
		if ticket != "" { // first: the session ends whether or not subscriptions wait
			if !allowed() {
				return nil
			}
			if err := send(map[string]any{"op": "reauthorize", "id": "r" + strconv.Itoa(pings), "ticket": ticket}); err != nil {
				return err
			}
			ticket = ""
		}
		s.mu.Lock()
		entries := append([]*streamSub(nil), s.subs...)
		removed := make([]bool, len(entries))
		for i, entry := range entries {
			removed[i] = entry.removed
		}
		s.mu.Unlock()
		// A withdrawn subscription is forgotten once nothing is left to tell the gateway about it: one still waiting for its answer is
		// kept, to be unsubscribed when the answer gives its ID.
		gone := map[*streamSub]bool{}
		defer func() { s.forget(gone) }()
		for i, entry := range entries {
			switch {
			case !sent[entry]:
				if removed[i] {
					gone[entry] = true
					continue
				}
				if !allowed() {
					return nil
				}
				sent[entry], entry.sent = true, true
				awaiting[entry.id] = append(awaiting[entry.id], entry)
				if err := send(entry.sub.command(entry.id)); err != nil {
					return err
				}
				// Only once it is written: a subscription given up is otherwise dropped without its refusal ever being told.
				gone[entry] = leaving[entry]
			case removed[i] && serverID[entry] != "":
				if !allowed() {
					return nil
				}
				if err := send(map[string]any{"op": "unsubscribe", "id": "u" + entry.id, "subscription_id": serverID[entry]}); err != nil {
					return err
				}
				gone[entry] = true
				delete(sent, entry)
				delete(serverID, entry)
			case removed[i] && refusedEntries[entry]:
				gone[entry] = true
				delete(sent, entry)
			}
		}
		return nil
	}

	pingTimer, stopPing := s.cfg.clock.After(s.cfg.pingEvery)
	deadTimer, stopDead := s.cfg.clock.After(s.cfg.deadAfter)
	helloTimer, stopHello := s.cfg.clock.After(streamHelloDeadline)
	var renewTimer <-chan time.Time
	stopRenew := func() {}
	defer func() { stopPing(); stopDead(); stopHello(); stopRenew() }()

	scheduleRenewal := func(at time.Time) {
		stopRenew()
		// No expiry ahead, no renewal: the gateway closes the connection when the session ends and the stream reconnects.
		if at.IsZero() || !at.After(s.cfg.clock.Now()) {
			renewTimer, stopRenew = nil, func() {}
			return
		}
		// Renew renewLead before the end, but never sooner than half the lifetime left or ten seconds from now: a session that lasts
		// less than renewLead must not be renewed in a loop, one session request after the other.
		left := at.Sub(s.cfg.clock.Now())
		renewTimer, stopRenew = s.cfg.clock.After(max(left-s.cfg.renewLead, left/2, minRenewWait))
	}

	for {
		select {
		case <-ctx.Done():
			_ = conn.CloseNow() // a close handshake waits up to 5 seconds for a gateway that stopped reading
			return attempt{}
		case <-helloTimer:
			helloTimer = nil
			if !hello {
				_ = conn.CloseNow() // a close frame would be waited for, up to 5 seconds
				ended := result(&StreamEndError{Reason: StreamReasonNoHello})
				ended.reason = StreamReasonNoHello
				return ended
			}
		case <-pingTimer:
			pings++
			if err := send(map[string]any{"op": "ping", "id": "p" + strconv.Itoa(pings)}); err != nil {
				return lost(err)
			}
			stopPing()
			pingTimer, stopPing = s.cfg.clock.After(s.cfg.pingEvery)
		case <-deadTimer:
			silent := s.cfg.clock.Now().Sub(lastRead)
			if queue.blocked() || silent < s.cfg.deadAfter {
				// The socket is waiting for the consumer, or it spoke since the timer was set: look again when it could be dead.
				stopDead()
				deadTimer, stopDead = s.cfg.clock.After(s.cfg.deadAfter - min(silent, s.cfg.deadAfter-time.Nanosecond))
				if queue.blocked() {
					lastRead = s.cfg.clock.Now()
				}
				continue
			}
			_ = conn.CloseNow()
			ended := result(&StreamEndError{Reason: StreamReasonSilent})
			ended.reason = StreamReasonSilent
			return ended
		case <-renewTimer:
			renewTimer, stopRenew = nil, func() {}
			if renewing.CompareAndSwap(false, true) {
				workers.Add(1)
				go func() {
					defer workers.Done()
					defer renewing.Store(false)
					next, err := s.sessions.Open(ctx, nil)
					if err != nil {
						if noToken(err) {
							signal(renewFailed)
						}
						return // else the socket ends with its session and the loop reconnects
					}
					if endpoint := s.ticketOf(next); endpoint != nil {
						select {
						case renewals <- endpoint.Ticket:
						default:
						}
					}
				}()
			}
		case <-renewFailed:
			renewFailures++
			stopRenew()
			renewTimer, stopRenew = s.cfg.clock.After(s.backoff(renewFailures))
		case ticket = <-renewals:
			if err := flush(); err != nil {
				return lost(err)
			}
		case <-pace:
			pace = nil
			if err := flush(); err != nil {
				return lost(err)
			}
		case <-s.wake:
			if hello {
				if err := flush(); err != nil {
					return lost(err)
				}
			}
		case received := <-frames:
			if received.err != nil {
				return s.endOfRead(received.err, result, goodbye, s.subscribed(refusedEntries))
			}
			lastRead = s.cfg.clock.Now()
			message := decodeStreamMessage(received.data)
			var ending *StreamSubscriptionRefusedError
			switch m := message.(type) {
			case *HelloMessage:
				hello = true
				greeted = s.cfg.clock.Now()
				clear(sent)
				clear(awaiting)
				clear(narrowed)
				scheduleRenewal(m.ExpiresAt)
				// What was taken away while disconnected shows as an account this hello no longer lists. A subscription with nothing
				// else is sent as it was, once, so that the refusal tells the caller, and is given up.
				_, leaving = s.narrow(s.access.greeted(m.Accounts), func(entry *streamSub) bool { return entry.sent })
				if err := flush(); err != nil {
					return lost(err)
				}
			case *AccessChangedMessage:
				// The gateway has narrowed what it holds, and does not widen it again: what a reconnect sends is narrowed the same way.
				// What still waits to be written is narrowed too.
				changed, over := s.narrow(s.access.changed(m), func(*streamSub) bool { return true })
				s.forget(over)
				// One that still waits to be written and was to be given up stays when its accounts are all back.
				for entry := range leaving {
					if _, lacking, _ := withoutAccounts(entry.sub, s.access.gone); !lacking {
						delete(leaving, entry)
					}
				}
				for _, waiting := range awaiting {
					for _, entry := range waiting {
						if changed[entry] || over[entry] {
							narrowed[entry] = true
						}
					}
				}
			case *SubscribedMessage:
				if entry := answeredBy(m.ID); entry != nil {
					delete(narrowed, entry)
					serverID[entry] = m.SubscriptionID
					if s.withdrawn(entry) {
						if err := flush(); err != nil {
							return lost(err)
						}
					}
				}
			case *ErrorMessage:
				// A refused subscribe gets no subscribed answer. Alone, it ends the stream, which would otherwise deliver nothing.
				if entry := answeredBy(m.ID); entry != nil {
					// The subscribe reached the gateway after the change it named an account of: it is sent once more, narrowed.
					if m.Code == "not_found" && narrowed[entry] {
						delete(narrowed, entry)
						delete(sent, entry)
						if err := flush(); err != nil {
							return lost(err)
						}
						continue
					}
					refusedEntries[entry] = true
					if !s.withdrawn(entry) && !s.subscribed(refusedEntries) {
						ending = &StreamSubscriptionRefusedError{SubscriptionID: entry.id, Code: m.Code, Message: m.Message}
					}
				}
			case *ReauthorizedMessage:
				renewFailures = 0
				scheduleRenewal(m.ExpiresAt)
			case *GoodbyeMessage:
				goodbye = m
			}
			if !queue.push(ctx, message) {
				_ = conn.CloseNow() // as above
				return attempt{}
			}
			lastRead = s.cfg.clock.Now() // the time the consumer took is not silence of the socket
			if ending != nil {
				_ = conn.CloseNow()
				ended := result(ending)
				ended.reason, ended.fatal = StreamReasonSubscriptionRefused, true
				return ended
			}
			switch m := message.(type) {
			case *HelloMessage:
				reconnected := s.everConnected.Swap(true)
				if !queue.push(ctx, &ConnectedMessage{Endpoint: s.endpoint, SessionID: m.SessionID, Reconnected: reconnected}) {
					_ = conn.CloseNow() // as above
					return attempt{}
				}
				lastRead = s.cfg.clock.Now() // as above: this push may have waited for the consumer too
			case *SubscribedMessage:
				// A subscription withdrawn before the gateway answered is withdrawn now that its ID is known.
				if err := flush(); err != nil {
					return lost(err)
				}
			}
		}
	}
}

// The gateway takes 20 commands of a connection at once and then 10 a second, refuses the rest and closes the socket (4429) after 50
// refusals in a row. The stream stays under that: 15 at once, then one every 125 ms.
const (
	commandBurst = 15
	commandEvery = 125 * time.Millisecond
)

// commandAllowance is how many commands a connection may send now.
type commandAllowance struct {
	clock StreamClock
	left  int
	since time.Time // when the last of left was earned
}

// take takes one command from the allowance. With none left it answers how long until the next is earned.
func (a *commandAllowance) take() (wait time.Duration, ok bool) {
	now := a.clock.Now()
	if earned := now.Sub(a.since) / commandEvery; earned > 0 {
		a.left = int(min(commandBurst, time.Duration(a.left)+min(earned, commandBurst)))
		a.since = a.since.Add(earned * commandEvery)
	}
	if a.left == commandBurst {
		a.since = now // a full allowance earns nothing
	}
	if a.left == 0 {
		return commandEvery - now.Sub(a.since), false
	}
	a.left--
	return 0, true
}

// endOfRead turns the end of a read into how the connection ended: the close code decides whether to reconnect and says why.
func (s *Stream) endOfRead(err error, result func(error) attempt, goodbye *GoodbyeMessage, subscribed bool) attempt {
	ended := result(nil)
	ended.code = websocket.CloseStatus(err)
	reason := StreamReasonConnectionLost
	switch ended.code {
	case closeProtocolError:
		reason = StreamReasonProtocolError
		ended.err, ended.fatal = ErrStreamProtocol, true
	case closeAccessRemoved:
		reason = StreamReasonAccessRemoved
		ended.err, ended.fatal = ErrStreamAccessRemoved, true
	case closeIdle:
		reason = StreamReasonIdle
		// With a subscription left there is still something to watch: it reconnects and subscribes again.
		ended.err, ended.fatal = ErrStreamIdle, !subscribed
	case closeReplaced:
		reason = StreamReasonReplaced
		if !s.cfg.reconnectReplaced {
			ended.err, ended.fatal = ErrStreamReplaced, true
		}
	case 4401:
		reason = StreamReasonSessionEnded
	case 4408:
		reason = StreamReasonTicketUsed
	case 4429:
		reason = StreamReasonRateLimited
	case 4500:
		reason = StreamReasonServerError
	case 4503:
		reason = StreamReasonRestart
	case 4509:
		reason = StreamReasonSlowConsumer
	case websocket.StatusNormalClosure, websocket.StatusGoingAway:
		reason = StreamReasonServerClosed
	}
	if reason == StreamReasonServerClosed && goodbye != nil && goodbye.Reason == "going_away" {
		reason = StreamReasonRestart
	}
	ended.reason = reason
	if ended.err == nil {
		ended.err = &StreamEndError{Reason: reason, Code: int(max(ended.code, 0)), cause: err}
	}
	return ended
}

// streamQueue is the bounded queue between the socket and the consumer.
type streamQueue struct {
	mu       sync.Mutex
	items    []StreamMessage
	capacity int
	notEmpty chan struct{} // signalled when a message was added or the queue finished
	notFull  chan struct{} // signalled when a message was taken
	done     bool
	err      error
	waiting  atomic.Bool // the socket waits for room
}

func newStreamQueue(capacity int) *streamQueue {
	return &streamQueue{capacity: capacity, notEmpty: make(chan struct{}, 1), notFull: make(chan struct{}, 1)}
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (q *streamQueue) blocked() bool { return q.waiting.Load() }

// push adds a message; a full queue drops its oldest quote for it, or waits for room. It returns false when the context ended.
func (q *streamQueue) push(ctx context.Context, message StreamMessage) bool {
	for {
		q.mu.Lock()
		if len(q.items) < q.capacity {
			q.items = append(q.items, message)
			q.mu.Unlock()
			q.waiting.Store(false)
			signal(q.notEmpty)
			return true
		}
		for i, queued := range q.items {
			if _, isQuote := queued.(*QuoteMessage); isQuote {
				q.items = append(append(q.items[:i:i], q.items[i+1:]...), message)
				q.mu.Unlock()
				signal(q.notEmpty)
				return true
			}
		}
		q.mu.Unlock()
		q.waiting.Store(true)
		select {
		case <-q.notFull:
		case <-ctx.Done():
			q.waiting.Store(false)
			return false
		}
	}
}

// pushFinal adds the last message of a stream, whatever the capacity: it is what the consumer reads before the stream ends.
func (q *streamQueue) pushFinal(message StreamMessage) {
	q.mu.Lock()
	q.items = append(q.items, message)
	q.mu.Unlock()
	signal(q.notEmpty)
}

func (q *streamQueue) finish(err error) {
	q.mu.Lock()
	q.done, q.err = true, err
	q.mu.Unlock()
	signal(q.notEmpty)
}

// pop waits for the next message. ok is false at the end of the stream, with the error it ended with.
func (q *streamQueue) pop() (StreamMessage, error, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			message := q.items[0]
			q.items = q.items[1:]
			q.mu.Unlock()
			signal(q.notFull)
			return message, nil, true
		}
		done, err := q.done, q.err
		q.mu.Unlock()
		if done {
			return nil, err, false
		}
		// The supervisor always finishes the queue when the context ends, after the last message (the EndedMessage), so there is nothing
		// else to wait for: returning on the context here would lose that last message.
		<-q.notEmpty
	}
}
