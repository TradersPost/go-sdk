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
	openFor(ctx context.Context, endpoint StreamEndpoint, now func() time.Time) (*StreamingSession, error)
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

	mu      sync.Mutex
	opening chan struct{} // closed when the request under way ends, so that two streams starting together make one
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

func (s *sharedStreaming) openFor(ctx context.Context, endpoint StreamEndpoint, now func() time.Time) (session *StreamingSession, err error) {
	// The lock is not held during a request: a stream that waits for the other one's can still be cancelled.
	var started time.Time
	done := make(chan struct{})
	for {
		s.mu.Lock()
		started = now() // read with the lock held: a time from before the other request would not count its session
		if s.session != nil && !s.taken[endpoint] && started.Sub(s.opened) >= 0 && started.Sub(s.opened) <= sharedSessionWindow {
			if ticket := endpointOf(s.session, endpoint); ticket != nil && !ticket.ExpiresAt.IsZero() && ticket.ExpiresAt.Sub(started) > sharedTicketLeft {
				s.taken[endpoint] = true
				shared := s.session
				s.mu.Unlock()
				return shared, nil
			}
		}
		opening := s.opening
		if opening == nil {
			break // with the lock held
		}
		s.mu.Unlock()
		select {
		case <-opening:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.session = nil // a ticket of an older session is never handed out after a newer one was asked for
	s.opening = done
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.opening = nil
		close(done)
		if err != nil || session == nil {
			return // a failed request is not kept
		}
		// The other endpoint can take its ticket only if the session says when it ends.
		other := MarketStream
		if endpoint == MarketStream {
			other = TradingStream
		}
		if ticket := endpointOf(session, other); ticket != nil && !ticket.ExpiresAt.IsZero() {
			s.session, s.opened, s.taken = session, started, map[StreamEndpoint]bool{endpoint: true}
		}
	}()
	if session, err = s.StreamingAPI.Open(ctx, nil); err != nil {
		return nil, err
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
