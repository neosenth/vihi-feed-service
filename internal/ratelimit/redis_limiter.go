package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local now = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])
local ttl = tonumber(ARGV[5])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local ts = tonumber(data[2])

if tokens == nil then
  tokens = capacity
end
if ts == nil then
  ts = now
end

local delta = math.max(0, now - ts)
tokens = math.min(capacity, tokens + (delta * rate))

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

redis.call("HMSET", key, "tokens", tokens, "ts", now)
redis.call("EXPIRE", key, ttl)

return {allowed, tokens}
`)

type RedisLimiter struct {
	client    *redis.Client
	keyPrefix string
}

func NewRedisLimiter(client *redis.Client, keyPrefix string) *RedisLimiter {
	return &RedisLimiter{client: client, keyPrefix: keyPrefix}
}

func (l *RedisLimiter) Allow(ctx context.Context, key string, rpm, burst int) (bool, error) {
	if l == nil || l.client == nil {
		return true, nil
	}
	if rpm <= 0 {
		rpm = 60
	}
	if burst <= 0 {
		burst = 20
	}
	ratePerSecond := float64(rpm) / 60.0
	if ratePerSecond <= 0 {
		ratePerSecond = 1
	}
	ttl := int(mathCeil(float64(burst)/ratePerSecond)) * 2
	if ttl < 60 {
		ttl = 60
	}
	fullKey := fmt.Sprintf("%s:%s", l.keyPrefix, key)
	now := float64(time.Now().UnixNano()) / float64(time.Second)
	values, err := tokenBucketScript.Run(
		ctx,
		l.client,
		[]string{fullKey},
		now,
		ratePerSecond,
		float64(burst),
		1,
		ttl,
	).Result()
	if err != nil {
		return false, err
	}
	result, ok := values.([]interface{})
	if !ok || len(result) == 0 {
		return false, fmt.Errorf("unexpected limiter response")
	}
	switch value := result[0].(type) {
	case int64:
		return value == 1, nil
	case float64:
		return value == 1, nil
	default:
		return false, fmt.Errorf("unexpected limiter response type %T", value)
	}
}

func mathCeil(value float64) int {
	intValue := int(value)
	if float64(intValue) == value {
		return intValue
	}
	return intValue + 1
}
