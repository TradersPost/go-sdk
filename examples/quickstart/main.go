package main

import (
	"context"
	"fmt"
	"os"

	"github.com/TradersPost/traderspost-go"
)

func main() {
	client := traderspost.NewClient(os.Getenv("TRADERSPOST_TOKEN"))

	strategies, _, err := client.Strategies.List(context.Background()).Owned(true).Execute()
	if err != nil {
		panic(err)
	}
	for _, strategy := range strategies.Data {
		fmt.Println(strategy.Name)
	}
}
