package server

import (
	common_interface "server/internal/server/common/interface"
	"server/internal/server/service/kafka"
)

type ServiceContainer struct {
	KafkaService common_interface.IKafkaService
}

func (sc *ServiceContainer) GetKafkaService() common_interface.IKafkaService {
	return sc.KafkaService
}

func (app *ServerApp) NewServiceContainer() common_interface.IServiceContainer {
	return &ServiceContainer{
		KafkaService: kafka.NewKafkaService(app),
	}
}
