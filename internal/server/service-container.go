package server

import (
	common_interface "server/internal/server/common/interface"
	"server/internal/server/service/kafka"
	ory_client "server/internal/server/service/ory-client"
	"server/internal/server/service/redis"
	"sync"
)

type ServiceContainer struct {
	app                        common_interface.IApp
	kafkaService               common_interface.IKafkaService
	loginAppEventConsumer      common_interface.IKafkaConsumer
	logoutAppEventConsumer     common_interface.IKafkaConsumer
	deleteAccountEventConsumer common_interface.IKafkaConsumer
	oryClient                  common_interface.IOryClient
	redisClient                common_interface.IRedisClient

	kafkaOnce                      sync.Once
	oryClientOnce                  sync.Once
	loginAppEventConsumerOnce      sync.Once
	logoutAppEventConsumerOnce     sync.Once
	redisOnce                      sync.Once
	deleteAccountEventConsumerOnce sync.Once
}

func (app *ServerApp) NewServiceContainer() common_interface.IServiceContainer {
	return &ServiceContainer{
		app: app,
	}
}

func (sc *ServiceContainer) GetRedisClient() common_interface.IRedisClient {
	sc.redisOnce.Do(func() {
		sc.redisClient = redis.NewRedisClient(sc.app)
	})
	return sc.redisClient
}

func (sc *ServiceContainer) GetKafkaService() common_interface.IKafkaService {
	sc.kafkaOnce.Do(func() {
		sc.kafkaService = kafka.NewKafkaService(sc.app)
	})
	return sc.kafkaService
}

func (sc *ServiceContainer) GetLoginAppEventConsumer() common_interface.IKafkaConsumer {
	sc.loginAppEventConsumerOnce.Do(func() {
		sc.loginAppEventConsumer = kafka.NewLoginAppEventConsumer(sc.app)
	})
	return sc.loginAppEventConsumer
}

func (sc *ServiceContainer) GetLogoutAppEventConsumer() common_interface.IKafkaConsumer {
	sc.logoutAppEventConsumerOnce.Do(func() {
		sc.logoutAppEventConsumer = kafka.NewLogoutAppEventConsumer(sc.app)
	})
	return sc.logoutAppEventConsumer
}

func (sc *ServiceContainer) GetDeleteAccountEventConsumer() common_interface.IKafkaConsumer {
	sc.deleteAccountEventConsumerOnce.Do(func() {
		sc.deleteAccountEventConsumer = kafka.NewDeleteAccountEventConsumer(sc.app)
	})
	return sc.deleteAccountEventConsumer
}

func (sc *ServiceContainer) GetOryClient() common_interface.IOryClient {
	sc.oryClientOnce.Do(func() {
		sc.oryClient = ory_client.NewOryClient(sc.app)
	})
	return sc.oryClient
}

// Add cleanup method to close all connections
func (s *ServiceContainer) Cleanup() {
	// Close Kafka service
	if s.kafkaService != nil {
		s.kafkaService.Close()
	}

	if s.loginAppEventConsumer != nil {
		s.loginAppEventConsumer.Close()
	}

	if s.logoutAppEventConsumer != nil {
		s.logoutAppEventConsumer.Close()
	}

	if s.deleteAccountEventConsumer != nil {
		s.deleteAccountEventConsumer.Close()
	}

	if s.redisClient != nil {
		s.redisClient.Close()
	}
}
