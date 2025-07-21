package server

import (
	common_interface "server/internal/server/common/interface"
	"server/internal/server/service/kafka"
	ory_client "server/internal/server/service/ory-client"
	"sync"
)

type ServiceContainer struct {
	app                   common_interface.IApp
	kafkaService          common_interface.IKafkaService
	loginAppEventConsumer common_interface.IKafkaConsumer
	oryClient             common_interface.IOryClient

	kafkaOnce                 sync.Once
	oryClientOnce             sync.Once
	loginAppEventConsumerOnce sync.Once
}

func (app *ServerApp) NewServiceContainer() common_interface.IServiceContainer {
	return &ServiceContainer{
		app: app,
	}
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
}
