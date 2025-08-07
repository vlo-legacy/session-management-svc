package common_interface

import (
	"time"

	client "github.com/ory/client-go"
)

type IOryClient interface {
	GetAPIClient() *client.APIClient // Assuming client is the Ory client package
	ExtendSessionCustom(sessionId string) error
}

type IRedisClient interface {
	Set(key string, value interface{}, expiration time.Duration) error // Use int64 for expiration in seconds
	Get(key string) (string, error)
	Delete(key string) (int64, error)
	Close() error
}
