package traderspost

import (
	"context"
	"testing"

	"github.com/coder/websocket"
)

// unreadingConn is the socket of a gateway that has stopped reading. A close handshake with it would wait for an answer that does not
// come, so StreamConn has none: the stream can only drop the socket. read is closed when the stream asks for the read number waitFor: every frame before it was taken.
type unreadingConn struct {
	scriptedConn
	waitFor, reads int
	read           chan struct{}
	closed         int
}

func (c *unreadingConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	if c.reads++; c.reads == c.waitFor {
		close(c.read)
	}
	return c.scriptedConn.Read(ctx)
}

func (c *unreadingConn) CloseNow() error {
	c.closed++
	return nil
}

func TestEndingAStreamNeverWaitsForTheGatewayToAnswerAClose(t *testing.T) {
	order := map[string]any{"type": "order", "ts": "2026-12-20T12:00:00Z"}
	for name, c := range map[string]struct {
		queueSize int
		frames    []map[string]any
		// stopAt is the message the consumer stops at, waitFor the read the stream has asked for by then.
		stopAt  string
		waitFor int
		stop    func(stream *Stream, cancel context.CancelFunc) (leave bool)
	}{
		"Close while nothing waits": {queueSize: 8, frames: []map[string]any{helloFrame()}, stopAt: "connected", waitFor: 2,
			stop: func(stream *Stream, _ context.CancelFunc) bool { stream.Close(); return false }},
		"the context while nothing waits": {queueSize: 8, frames: []map[string]any{helloFrame()}, stopAt: "connected", waitFor: 2,
			stop: func(_ *Stream, cancel context.CancelFunc) bool { cancel(); return false }},
		// The queue holds one message and the consumer takes no more: the stream is waiting for room when the loop is left.
		"leaving the loop while a message of the gateway waits": {queueSize: 1, frames: []map[string]any{helloFrame(), order, order}, stopAt: "connected", waitFor: 4,
			stop: func(*Stream, context.CancelFunc) bool { return true }},
		"leaving the loop while the connected message waits": {queueSize: 1, frames: []map[string]any{helloFrame()}, stopAt: "connecting", waitFor: 2,
			stop: func(*Stream, context.CancelFunc) bool { return true }},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &unreadingConn{scriptedConn: scriptedConn{frames: c.frames}, waitFor: c.waitFor, read: make(chan struct{})}
			stream := NewStream(sessionsWithURL(), TradingStream, WithStreamQueueSize(c.queueSize), dialing(func() StreamConn { return conn }))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			for message := range stream.Messages(ctx) {
				if message != nil && message.StreamType() == c.stopAt {
					<-conn.read
					if c.stop(stream, cancel) {
						break
					}
				}
			}
			if conn.closed == 0 {
				t.Fatal("want the socket dropped")
			}
		})
	}
}
