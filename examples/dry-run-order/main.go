package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/TradersPost/traderspost-go-sdk"
)

func main() {
	ctx := context.Background()
	client, err := traderspost.NewClient() // reads the token from TRADERSPOST_TOKEN
	if err != nil {
		log.Fatal(err)
	}

	for strategy, err := range client.Strategies.ListAll(ctx, &traderspost.ListStrategiesParams{Owned: traderspost.Ptr(true)}) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(strategy.Id, strategy.Name)
	}

	// A preview is a dry run: nothing is sent to the broker, and no Idempotency-Key goes with it.
	account := os.Getenv("TRADERSPOST_CONNECTION_ACCOUNT_ID")
	if account == "" {
		return
	}
	input := traderspost.CreateOrderInput{
		Symbol:    "AAPL",
		Side:      traderspost.OrderSideBuy,
		OrderType: traderspost.OrderTypeMarket,
		Quantity:  traderspost.Ptr(traderspost.Decimal("1")),
	}
	plan, err := client.Orders.PreviewCreate(ctx, account, input, nil)
	if err != nil {
		var apiErr *traderspost.Error
		if errors.As(err, &apiErr) {
			log.Fatalf("%d %s %s (request %s)", apiErr.StatusCode, apiErr.Code, apiErr.Message, apiErr.RequestID)
		}
		log.Fatal(err) // no answer, a timeout, a bad argument
	}
	fmt.Println(plan.Warnings, plan.BlockedBy)
}
