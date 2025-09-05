package server

import (
	"context"
	"log"
	"os"
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
	"github.com/sirupsen/logrus"
)

type ServerApp struct {
	cfg              *common_config.AppConfig
	logger           *logrus.Logger
	logrusEntry      *logrus.Entry
	exePath          string
	ctx              context.Context
	serviceContainer common_interface.IServiceContainer
}

func RunServerApp(log *logrus.Logger) (err error) {
	_ = godotenv.Load(".env")

	ctx, cancel := context.WithCancel(context.Background())

	app := &ServerApp{
		cfg: &common_config.AppConfig{
			HTTPPort: "4437",
		},
		logger: log,
		ctx:    ctx,
	}

	app.exePath, err = os.Executable()
	if err != nil {
		return err
	}
	app.LoadConfig()

	app.logrusEntry = logrus.NewEntry(app.logger)

	app.InitServiceContainer()

	app.StartBackgroundService()

	defer app.SetupGracefulShutdown(cancel)

	return app.StartServer()
}

func (app *ServerApp) SetupGracefulShutdown(cancel context.CancelFunc) {
	app.logger.Info("Performing final cleanup...")
	if app.serviceContainer != nil {
		app.serviceContainer.Cleanup()
	}
	cancel()
}

func (app *ServerApp) InitServiceContainer() {
	app.serviceContainer = app.NewServiceContainer()
	if app.serviceContainer == nil {
		app.logger.Fatal("Failed to initialize service container")
		return
	}
	app.logger.Info("Service container initialized successfully")
}

func (app *ServerApp) StartServer() error {
	return app.RunHTTPServer(app.ctx, app.cfg.HTTPPort)
}

func (app *ServerApp) GetContext() context.Context {
	return app.ctx
}

func (app *ServerApp) GetConfig() *common_config.AppConfig {
	return app.cfg
}

func (app *ServerApp) GetLogger() *logrus.Logger {
	return app.logger
}

func (app *ServerApp) GetServiceContainer() common_interface.IServiceContainer {
	return app.serviceContainer
}

func (app *ServerApp) LoadConfig() {
	// Load configuration from environment variables or other sources
	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		app.logger.Fatal("KAFKA_BROKERS environment variable is not set")
	}
	if oryKratosAdminUrl := os.Getenv("ORY_KRATOS_ADMIN_URL"); oryKratosAdminUrl == "" {
		app.logger.Fatal("ORY_KRATOS_ADMIN_URL environment variable is not set")
	}

	app.cfg.ORYKratosAdminURL = os.Getenv("ORY_KRATOS_ADMIN_URL")
	app.cfg.SpanSessionExpand = os.Getenv("SPAN_SESSION_EXPAND")
	app.cfg.KafkaBrokers = strings.Split(kafkaBrokers, ",")
	app.cfg.RedisHost = os.Getenv("REDIS_HOST")
	app.cfg.RedisPort = os.Getenv("REDIS_PORT")
	app.cfg.RedisPassword = os.Getenv("REDIS_PASSWORD")

	redisDB := os.Getenv("REDIS_DB")
	if redisDB != "" {
		redisDBInt, err := strconv.Atoi(redisDB)
		if err != nil {
			log.Fatal("Invalid REDIS_DB value, must be an integer")
		}
		app.cfg.RedisDB = redisDBInt
	} else {
		app.cfg.RedisDB = 0 // default DB
	}

	app.cfg.RedisClusterMode = strings.ToLower(os.Getenv("REDIS_CLUSTER_MODE")) == "true"

	if app.cfg.RedisHost == "" || app.cfg.RedisPort == "" {
		app.logger.Fatal("REDIS_HOST and REDIS_PORT environment variables must be set")
	}

	app.cfg.HTTPPort = os.Getenv("HTTP_PORT")
	if app.cfg.HTTPPort == "" {
		app.cfg.HTTPPort = "4437"
	}
	if app.cfg.SpanSessionExpand == "" {
		app.cfg.SpanSessionExpand = "24h"
	}
}
