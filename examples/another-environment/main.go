package main

import (
	"fmt"
	"log"

	"github.com/TradersPost/traderspost-go-sdk"
)

// Points the client at a development or staging stack with a private certificate authority. Nothing here runs against the API.
func main() {
	// 1. Options: the address is only ever what you pass. A path on either address is kept as a prefix.
	client, err := traderspost.NewClient(
		traderspost.WithToken("tp_pat_dev"),
		traderspost.WithBaseURL("https://api.dev.example.test"),
		traderspost.WithGatewayURL("wss://stream.dev.example.test"),
		traderspost.WithCABundle("/path/to/dev-ca.pem"),
	)
	if err != nil {
		log.Fatal(err)
	}

	// 2. For development, tests and the CI of your own app: TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL,
	//    read only when you call NewClientFromEnv (an option you pass still wins; an empty variable is not set).
	fromTheEnvironment, err := traderspost.NewClientFromEnv(traderspost.WithCABundle("/path/to/dev-ca.pem"))
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(client != nil, fromTheEnvironment != nil)
}
