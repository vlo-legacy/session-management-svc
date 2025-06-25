package server

import (
	common_interface "server/internal/server/common/interface"
	"server/internal/server/service/kafka"
	ory_client "server/internal/server/service/kafka/ory-client"
	"sync"
)

type ServiceContainer struct {
	app                   common_interface.IApp
	KafkaService          common_interface.IKafkaService
	LoginAppEventConsumer common_interface.IKafkaConsumer
	OryClient             common_interface.IOryClient
	mu                    sync.Mutex
}

func (app *ServerApp) NewServiceContainer() common_interface.IServiceContainer {
	return &ServiceContainer{
		app: app,
	}
}

func (sc *ServiceContainer) GetKafkaService() common_interface.IKafkaService {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.KafkaService == nil {
		sc.KafkaService = kafka.NewKafkaService(sc.app)
	}
	return sc.KafkaService
}

func (sc *ServiceContainer) GetLoginAppEventConsumer() common_interface.IKafkaConsumer {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.LoginAppEventConsumer == nil {
		sc.LoginAppEventConsumer = kafka.NewLoginAppEventConsumer(sc.app)
	}
	return sc.LoginAppEventConsumer
}

func (sc *ServiceContainer) GetOryClient() common_interface.IOryClient {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.OryClient == nil {
		sc.OryClient = ory_client.NewOryClient(sc.app)
	}
	return sc.OryClient
}
