package main

import (
	"context"
	"fmt"
	"os"

	sdk "github.com/TradersPost/go-sdk/generated"
)

func main() {
	client := sdk.NewAPIClient(sdk.NewConfiguration())
	ctx := context.WithValue(context.Background(), sdk.ContextAccessToken, os.Getenv("TRADERSPOST_TOKEN"))

	strategies, _, err := client.StrategiesAPI.StrategiesList(ctx).Owned(true).Execute()
	if err != nil {
		panic(err)
	}
	for _, strategy := range strategies.Data {
		fmt.Println(strategy.Name)
	}
}
