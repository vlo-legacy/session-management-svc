package server

import (
	"context"
	"os"
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"
	"strings"

	"github.com/joho/godotenv"
	"github.com/sirupsen/logrus"
)

type ServerApp struct {
	cfg              *common_config.AppConfig
	logger           *logrus.Logger
	logrusEntry      *logrus.Entry
	exePath          string
	serviceContainer common_interface.IServiceContainer
	ctx              context.Context
}

func RunServerApp(log *logrus.Logger) (err error) {
	_ = godotenv.Load(".env")

	app := &ServerApp{
		cfg: &common_config.AppConfig{
			HTTPPort: "4437",
		},
		logger: log,
		ctx:    context.Background(),
	}

	app.exePath, err = os.Executable()
	if err != nil {
		return err
	}
	app.LoadConfig()

	app.logrusEntry = logrus.NewEntry(app.logger)

	app.InitServiceContainer()

	return app.StartServer()
}

func (app *ServerApp) InitServiceContainer() {
	app.serviceContainer = app.NewServiceContainer()
}

func (app *ServerApp) StartServer() error {
	return app.RunHTTPServer(context.Background(), app.cfg.HTTPPort)
}

func (app *ServerApp) GetContext() context.Context {
	return app.ctx
}

func (app *ServerApp) GetConfig() *common_config.AppConfig {
	return app.cfg
}

func (app *ServerApp) GetServiceContainer() common_interface.IServiceContainer {
	return app.serviceContainer
}

func (app *ServerApp) GetLogger() *logrus.Logger {
	return app.logger
}

func (app *ServerApp) LoadConfig() {
	// Load configuration from environment variables or other sources
	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		logrus.Fatal("KAFKA_BROKERS environment variable is not set")
	}
	app.cfg.KafkaBrokers = strings.Split(kafkaBrokers, ",")
	app.cfg.HTTPPort = os.Getenv("HTTP_PORT")
	if app.cfg.HTTPPort == "" {
		app.cfg.HTTPPort = "4437"
	}
}
