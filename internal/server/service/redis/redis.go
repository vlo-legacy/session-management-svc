package redis

import (
	"context"
	"fmt"
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisClient struct {
	appConfig *common_config.AppConfig
	client    redis.UniversalClient
	ctx       context.Context
}

func NewRedisClient(iapp common_interface.IApp) *RedisClient {
	appConfig := iapp.GetConfig()
	var client redis.UniversalClient
	if appConfig.RedisClusterMode {
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs: []string{appConfig.RedisHost + ":" + appConfig.RedisPort},
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:     appConfig.RedisHost + ":" + appConfig.RedisPort,
			Password: appConfig.RedisPassword,
			DB:       appConfig.RedisDB,
		})
	}

	pingResult, pingErr := client.Ping(iapp.GetContext()).Result()
	fmt.Printf("Redis ping result: %v, error: %v\n", pingResult, pingErr)

	return &RedisClient{
		appConfig: appConfig,
		client:    client,
		ctx:       iapp.GetContext(),
	}
}

// Set sets a key-value pair with an expiration.
func (s *RedisClient) Set(key string, value interface{}, expiration time.Duration) error {
	return s.client.Set(s.ctx, key, value, expiration).Err()
}

// Get retrieves the value for a given key.
func (s *RedisClient) Get(key string) (string, error) {
	return s.client.Get(s.ctx, key).Result()
}

// Delete removes a key from Redis.
func (s *RedisClient) Delete(key string) (int64, error) {
	result := s.client.Del(s.ctx, key)
	return result.Val(), result.Err()
}

func (s *RedisClient) Close() error {
	return s.client.Close()
}
