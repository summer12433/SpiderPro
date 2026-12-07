// Package redisstream contains the explicit Redis Streams boundary used by
// the Gateway relay and source. Redis is transport only: PostgreSQL remains
// the source of task state and resolution.
package redisstream

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	redis "github.com/redis/go-redis/v9"
)

const (
	DefaultStream = "crawler:dispatch:v1"
	DefaultGroup  = "crawler-gateway-v1"
	NewEntries    = ">"
	PendingStart  = "0-0"
)

// Error is intentionally code-only. Redis URLs, values, and task payloads
// must never escape into logs or RPC errors.
type Error struct{ Code string }

func (e *Error) Error() string { return e.Code }

func fail(code string) error { return &Error{Code: code} }

// StreamEntry is the small, validated projection consumed by Gateway code.
// The stream entry ID is not a dispatch ID; both are retained so a later,
// durable resolution can XACK the exact delivery.
type StreamEntry struct {
	ID     string
	Values map[string]string
}

// String deliberately omits Values: a Redis entry may contain task payload
// and lease material, so accidental test or operator logging stays metadata-
// only.
func (e StreamEntry) String() string { return "StreamEntry{id=" + e.ID + "}" }

// Client is the minimum Redis Streams command surface. Tests use a fake
// implementation; production wires GoRedisClient to an explicitly supplied
// go-redis client (no DSN/environment lookup here).
type Client interface {
	XGroupCreate(context.Context, string, string, string, bool) error
	XAdd(context.Context, string, map[string]string) (string, error)
	XReadGroup(context.Context, string, string, string, int, time.Duration) ([]StreamEntry, error)
	XAutoClaim(context.Context, string, string, string, time.Duration, string, int) (string, []StreamEntry, error)
	XAck(context.Context, string, string, ...string) (int64, error)
	XDel(context.Context, string, ...string) (int64, error)
}

// GoRedisClient adapts a caller-owned go-redis client. The caller owns
// lifecycle, authentication, TLS, and endpoint configuration.
type GoRedisClient struct{ client redis.UniversalClient }

func NewGoRedisClient(client redis.UniversalClient) (*GoRedisClient, error) {
	if client == nil || nilLike(client) {
		return nil, fail("REDIS_CLIENT_INVALID")
	}
	return &GoRedisClient{client: client}, nil
}

func nilLike(value any) bool {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Func, reflect.Slice, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

func (c *GoRedisClient) XGroupCreate(ctx context.Context, stream, group, start string, mkstream bool) error {
	if stream == "" || group == "" || start == "" {
		return fail("REDIS_GROUP_ARGUMENT_INVALID")
	}
	err := c.client.XGroupCreateMkStream(ctx, stream, group, start).Err()
	if !mkstream {
		err = c.client.XGroupCreate(ctx, stream, group, start).Err()
	}
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fail("REDIS_GROUP_CREATE_FAILED")
	}
	return nil
}

func (c *GoRedisClient) XAdd(ctx context.Context, stream string, values map[string]string) (string, error) {
	if stream == "" || len(values) == 0 {
		return "", fail("REDIS_XADD_ARGUMENT_INVALID")
	}
	encoded := make(map[string]any, len(values))
	for key, value := range values {
		if key == "" || value == "" {
			return "", fail("REDIS_XADD_FIELD_INVALID")
		}
		encoded[key] = value
	}
	args := &redis.XAddArgs{Stream: stream, Values: encoded}
	id, err := c.client.XAdd(ctx, args).Result()
	if err != nil {
		return "", fail("REDIS_XADD_FAILED")
	}
	return id, nil
}

func (c *GoRedisClient) XReadGroup(ctx context.Context, group, consumer, stream string, count int, block time.Duration) ([]StreamEntry, error) {
	if group == "" || consumer == "" || stream == "" || count < 1 || count > 256 || block < 0 {
		return nil, fail("REDIS_XREAD_ARGUMENT_INVALID")
	}
	items, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: group, Consumer: consumer, Streams: []string{stream, NewEntries}, Count: int64(count), Block: block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fail("REDIS_XREAD_FAILED")
	}
	return flatten(items)
}

func (c *GoRedisClient) XAutoClaim(ctx context.Context, stream, group, consumer string, minIdle time.Duration, start string, count int) (string, []StreamEntry, error) {
	if stream == "" || group == "" || consumer == "" || minIdle < 0 || start == "" || count < 1 || count > 256 {
		return "", nil, fail("REDIS_XAUTOCLAIM_ARGUMENT_INVALID")
	}
	items, next, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: stream, Group: group, Consumer: consumer, MinIdle: minIdle, Start: start, Count: int64(count),
	}).Result()
	if errors.Is(err, redis.Nil) {
		return next, nil, nil
	}
	if err != nil {
		return "", nil, fail("REDIS_XAUTOCLAIM_FAILED")
	}
	entries := make([]StreamEntry, 0, len(items))
	for _, item := range items {
		values, err := valuesToStrings(item.Values)
		if err != nil {
			return "", nil, err
		}
		entries = append(entries, StreamEntry{ID: item.ID, Values: values})
	}
	return next, entries, nil
}

func (c *GoRedisClient) XAck(ctx context.Context, stream, group string, ids ...string) (int64, error) {
	if stream == "" || group == "" || len(ids) == 0 {
		return 0, fail("REDIS_XACK_ARGUMENT_INVALID")
	}
	for _, id := range ids {
		if id == "" {
			return 0, fail("REDIS_XACK_ARGUMENT_INVALID")
		}
	}
	n, err := c.client.XAck(ctx, stream, group, ids...).Result()
	if err != nil {
		return 0, fail("REDIS_XACK_FAILED")
	}
	return n, nil
}

func (c *GoRedisClient) XDel(ctx context.Context, stream string, ids ...string) (int64, error) {
	if stream == "" || len(ids) == 0 {
		return 0, fail("REDIS_XDEL_ARGUMENT_INVALID")
	}
	for _, id := range ids {
		if id == "" {
			return 0, fail("REDIS_XDEL_ARGUMENT_INVALID")
		}
	}
	n, err := c.client.XDel(ctx, stream, ids...).Result()
	if err != nil {
		return 0, fail("REDIS_XDEL_FAILED")
	}
	return n, nil
}

func flatten(streams []redis.XStream) ([]StreamEntry, error) {
	var result []StreamEntry
	for _, stream := range streams {
		for _, item := range stream.Messages {
			values, err := valuesToStrings(item.Values)
			if err != nil {
				return nil, err
			}
			result = append(result, StreamEntry{ID: item.ID, Values: values})
		}
	}
	return result, nil
}

func valuesToStrings(values map[string]any) (map[string]string, error) {
	result := make(map[string]string, len(values))
	for key, raw := range values {
		if key == "" {
			return nil, fail("REDIS_STREAM_FIELD_INVALID")
		}
		switch value := raw.(type) {
		case string:
			result[key] = value
		case []byte:
			result[key] = string(value)
		default:
			return nil, fail("REDIS_STREAM_FIELD_INVALID")
		}
	}
	return result, nil
}
