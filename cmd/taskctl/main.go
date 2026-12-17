package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	command := os.Args[1]
	flags := flag.NewFlagSet(command, flag.ExitOnError)
	addr := flags.String("addr", env("TASKQUEUE_ADDR", "localhost:9090"), "gRPC address")
	token := flags.String("token", os.Getenv("TASKQUEUE_TOKEN"), "JWT bearer token")
	queueDefault := "default"
	if command == "list" {
		queueDefault = ""
	}
	queue := flags.String("queue", queueDefault, "queue name (list defaults to all queues)")
	payloadText := flags.String("payload", "", "JSON payload for submit")
	maxAttempts := flags.Int("max-attempts", 5, "maximum job attempts")
	scheduledAt := flags.String("scheduled-at", "", "optional RFC3339 schedule time")
	id := flags.String("id", "", "job UUID")
	statusFilter := flags.String("status", "", "job status filter")
	limit := flags.Int("limit", 25, "list limit")
	_ = flags.Parse(os.Args[2:])
	if *token == "" {
		fail("TASKQUEUE_TOKEN or -token is required")
	}
	if command == "submit" && *payloadText == "" {
		fail("submit requires -payload")
	}
	if (command == "get" || command == "cancel") && *id == "" {
		fail(command + " requires -id")
	}

	requestValues := map[string]any{}
	method := ""
	switch command {
	case "submit":
		var payload any
		if err := json.Unmarshal([]byte(*payloadText), &payload); err != nil {
			fail("invalid JSON payload: " + err.Error())
		}
		requestValues = map[string]any{"queue": *queue, "payload": payload, "max_attempts": float64(*maxAttempts)}
		if *scheduledAt != "" {
			requestValues["scheduled_at"] = *scheduledAt
		}
		method = "SubmitJob"
	case "get":
		requestValues["id"] = *id
		method = "GetJob"
	case "list":
		requestValues["queue"] = *queue
		requestValues["status"] = *statusFilter
		requestValues["limit"] = float64(*limit)
		method = "ListJobs"
	case "cancel":
		requestValues["id"] = *id
		method = "CancelJob"
	default:
		usage()
	}
	request, err := structpb.NewStruct(requestValues)
	if err != nil {
		fail(err.Error())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+*token)
	connection, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fail(err.Error())
	}
	defer connection.Close()
	response := new(structpb.Struct)
	if err := connection.Invoke(ctx, "/taskqueue.v1.TaskQueue/"+method, request, response); err != nil {
		fail(err.Error())
	}
	encoded, err := json.MarshalIndent(response.AsMap(), "", "  ")
	if err != nil {
		fail(err.Error())
	}
	fmt.Println(string(encoded))
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: taskctl <submit|get|list|cancel> [flags]")
	os.Exit(2)
}

func fail(message string) {
	fmt.Fprintln(os.Stderr, message)
	os.Exit(1)
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
