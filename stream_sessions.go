package traderspost

import (
	"context"
	"net/http"
	"sync"
	"time"
)

const (
	// sharedSessionWindow is how long after a session was opened for one endpoint the other endpoint of the client may take its ticket.
	sharedSessionWindow = 10 * time.Second
	// sharedTicketLeft is how much life a ticket must have left to be handed out.
	sharedTicketLeft = 10 * time.Second
)

// sessionSharer is what a Stream asks of the sessions of a client (client.Streaming is one): a session for one endpoint, which the
// client may have opened a moment ago for the other endpoint. Any other StreamSessions opens a session for every connection.
type sessionSharer interface {
	openFor(ctx context.Context, endpoint StreamEndpoint, now time.Time) (*StreamingSession, error)
}

// sharedStreaming is Client.Streaming: the generated group, and the one session request that the market and the trading stream of a
// client share. One response holds a ticket for each endpoint; a ticket is used once, by its own endpoint, so the second stream to
// connect takes the ticket the first left unused, if it asks within sharedSessionWindow and the ticket has more than sharedTicketLeft
// left. Open itself (the call of a caller, and the renewal of a session) always makes a request.
type sharedStreaming struct {
	StreamingAPI

	// gateway and socket are what the client was given for its streams (WithGatewayURL, WithCABundle): a stream uses them unless it was
	// given its own.
	gateway string
	socket  *http.Client

	mu      sync.Mutex // held during the request, so that two streams starting together make one
	opened  time.Time
	session *StreamingSession
	taken   map[StreamEndpoint]bool
}

func endpointOf(session *StreamingSession, endpoint StreamEndpoint) *StreamingEndpoint {
	if endpoint == MarketStream {
		return session.Endpoints.Market
	}
	return session.Endpoints.Trading
}

func (s *sharedStreaming) openFor(ctx context.Context, endpoint StreamEndpoint, now time.Time) (*StreamingSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.session != nil && !s.taken[endpoint] && now.Sub(s.opened) >= 0 && now.Sub(s.opened) <= sharedSessionWindow {
		if ticket := endpointOf(s.session, endpoint); ticket != nil && !ticket.ExpiresAt.IsZero() && ticket.ExpiresAt.Sub(now) > sharedTicketLeft {
			s.taken[endpoint] = true
			return s.session, nil
		}
	}

	s.session = nil // a ticket of an older session is never handed out after a newer one was asked for
	session, err := s.StreamingAPI.Open(ctx, nil)
	if err != nil {
		return nil, err // a failed request is not kept
	}
	// The other endpoint can take its ticket only if the session says when it ends.
	other := MarketStream
	if endpoint == MarketStream {
		other = TradingStream
	}
	if ticket := endpointOf(session, other); ticket != nil && !ticket.ExpiresAt.IsZero() {
		s.session, s.opened, s.taken = session, now, map[StreamEndpoint]bool{endpoint: true}
	}
	return session, nil
}

// streamDefaults is what a Stream asks of the sessions of a client besides the sessions: the gateway and the HTTP client of the socket.
type streamDefaults interface {
	gatewayURL() string
	socketClient() *http.Client
}

func (s *sharedStreaming) gatewayURL() string { return s.gateway }

func (s *sharedStreaming) socketClient() *http.Client { return s.socket }
