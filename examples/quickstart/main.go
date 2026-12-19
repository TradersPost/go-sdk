package main

import (
	"context"
	"fmt"
	"os"

	"github.com/TradersPost/traderspost-go"
)

func main() {
	client := traderspost.NewAPIClient(traderspost.NewConfiguration())
	ctx := context.WithValue(context.Background(), traderspost.ContextAccessToken, os.Getenv("TRADERSPOST_TOKEN"))

	strategies, _, err := client.StrategiesAPI.StrategiesList(ctx).Owned(true).Execute()
	if err != nil {
		panic(err)
	}
	for _, strategy := range strategies.Data {
		fmt.Println(strategy.Name)
	}
}
