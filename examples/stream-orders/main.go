package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/TradersPost/traderspost-go-sdk"
)

func main() {
	client, err := traderspost.NewClient() // reads the token from TRADERSPOST_TOKEN
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Orders and positions come on the trading endpoint (scope stream:trading), with a snapshot first.
	stream := traderspost.NewStream(client.Streaming, traderspost.TradingStream,
		traderspost.WithStreamSubscription(traderspost.TradingSubscription()))
	defer stream.Close()

	for message, err := range stream.Messages(ctx) {
		if err != nil {
			log.Fatal(err) // the stream ended for a reason a reconnect cannot fix (access removed, protocol error)
		}
		switch m := message.(type) {
		case *traderspost.SnapshotMessage:
			// The full state of the account: replace what you hold with it.
			fmt.Println("snapshot of", m.Stream, "with", len(m.Orders), "orders and", len(m.Positions), "positions")
		case *traderspost.OrderMessage:
			fmt.Println(m.Event, m.Data.Symbol, m.Data.Status, m.Data.FilledQuantity)
		case *traderspost.PositionMessage:
			fmt.Println("position", m.Data.Symbol, m.Data.Quantity)
		case *traderspost.ReconnectingMessage:
			fmt.Println("reconnecting in", m.Wait, "after", m.Reason) // the client resubscribes by itself
		}
	}
}
