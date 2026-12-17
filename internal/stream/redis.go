package stream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Message struct {
	ID    string
	JobID string
}

type Redis struct {
	client *redis.Client
	stream string
	group  string
}

func Open(ctx context.Context, redisURL, streamName, groupName string) (*Redis, error) {
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse REDIS_URL: %w", err)
	}
	client := redis.NewClient(options)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect to Redis: %w", err)
	}
	if err := client.XGroupCreateMkStream(ctx, streamName, groupName, "0").Err(); err != nil && !isBusyGroup(err) {
		_ = client.Close()
		return nil, fmt.Errorf("create Redis consumer group: %w", err)
	}
	return &Redis{client: client, stream: streamName, group: groupName}, nil
}

func (r *Redis) Close() error                   { return r.client.Close() }
func (r *Redis) Ping(ctx context.Context) error { return r.client.Ping(ctx).Err() }

func (r *Redis) Publish(ctx context.Context, jobID string) error {
	return r.client.XAdd(ctx, &redis.XAddArgs{
		Stream: r.stream,
		Values: map[string]any{"job_id": jobID},
	}).Err()
}

func (r *Redis) Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]Message, error) {
	result, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: r.group, Consumer: consumer, Streams: []string{r.stream, ">"}, Count: count, Block: block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return flatten(result), nil
}

func (r *Redis) Reclaim(ctx context.Context, consumer string, minIdle time.Duration, count int64) ([]Message, error) {
	messages, _, err := r.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: r.stream, Group: r.group, Consumer: consumer, MinIdle: minIdle, Start: "0-0", Count: count,
	}).Result()
	if err != nil {
		return nil, err
	}
	return flatten([]redis.XStream{{Stream: r.stream, Messages: messages}}), nil
}

func (r *Redis) Ack(ctx context.Context, messageID string) error {
	return r.client.XAck(ctx, r.stream, r.group, messageID).Err()
}

func flatten(streams []redis.XStream) []Message {
	var messages []Message
	for _, item := range streams {
		for _, entry := range item.Messages {
			jobID, ok := entry.Values["job_id"].(string)
			if ok && jobID != "" {
				messages = append(messages, Message{ID: entry.ID, JobID: jobID})
			}
		}
	}
	return messages
}

func isBusyGroup(err error) bool {
	return err != nil && len(err.Error()) >= 9 && err.Error()[:9] == "BUSYGROUP"
}
