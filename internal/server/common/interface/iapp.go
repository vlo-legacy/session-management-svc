package common_interface

import (
	"context"

	common_config "server/internal/server/common/config"

	"github.com/sirupsen/logrus"
)

type IApp interface {
	GetContext() context.Context
	GetConfig() *common_config.AppConfig
	GetLogger() *logrus.Logger
	GetServiceContainer() IServiceContainer
	NewServiceContainer() IServiceContainer
}

type IServiceContainer interface {
	GetKafkaService() IKafkaService
	GetLoginAppEventConsumer() IKafkaConsumer
	GetOryClient() IOryClient
	Cleanup()
}
