package main

import (
	"context"
	"fmt"
	"log"

	"github.com/TradersPost/traderspost-go-sdk"
)

func main() {
	client, err := traderspost.NewClient() // reads the token from TRADERSPOST_TOKEN
	if err != nil {
		log.Fatal(err)
	}

	strategies, err := client.Strategies.List(context.Background(), &traderspost.ListStrategiesParams{Owned: traderspost.Ptr(true)})
	if err != nil {
		log.Fatal(err)
	}
	for _, strategy := range strategies.Data {
		fmt.Println(strategy.Name)
	}
}
