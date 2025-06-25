package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	common_config "server/internal/server/common/config"
	common_dto_api "server/internal/server/common/dto/api"
	common_interface "server/internal/server/common/interface"

	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
)

type LoginAppEventConsumer struct {
	consumerName string
	appConfig    *common_config.AppConfig
	ctx          context.Context
	logger       *logrus.Logger
	brokers      []string
	app          common_interface.IApp
}

func NewLoginAppEventConsumer(app common_interface.IApp) *LoginAppEventConsumer {
	return &LoginAppEventConsumer{
		consumerName: "LoginAppEventConsumer",
		appConfig:    app.GetConfig(),
		ctx:          app.GetContext(),
		brokers:      app.GetConfig().KafkaBrokers,
		logger:       app.GetLogger(),
		app:          app,
	}
}

func (c *LoginAppEventConsumer) StartConsuming(topic string, groupID string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  c.brokers,
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})

	defer reader.Close()

	for {
		select {
		case <-c.ctx.Done():
			c.logger.Infof("%v shutting down due to context cancellation", c.consumerName)
			return c.ctx.Err()
		default:
			msg, err := reader.ReadMessage(c.ctx)
			if err != nil {
				if c.ctx.Err() != nil {
					c.logger.Infof("%v context cancelled: %v", c.consumerName, c.ctx.Err())
					return c.ctx.Err()
				}
				c.logger.Errorf("%v read message error: %v", c.consumerName, err)
				continue
			}
			c.handler(msg)
		}
	}
}

func (c *LoginAppEventConsumer) handler(msg kafka.Message) {
	var launchAppActionDTO common_dto_api.LaunchAppActionDTO
	err := json.NewDecoder(bytes.NewReader(msg.Value)).Decode(&launchAppActionDTO)
	if err != nil {
		c.logger.Errorf("Failed to decode message: %v", err)
		return
	}

	resp, r, err := c.app.GetServiceContainer().GetOryClient().GetAPIClient().IdentityAPI.ExtendSession(c.ctx, launchAppActionDTO.SessionId).Execute()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error when calling `IdentityAPI.ExtendSession``: %v\n", err)
		fmt.Fprintf(os.Stderr, "Full HTTP response: %v\n", r)
	}
	// response from `ExtendSession`: Session
	fmt.Fprintf(os.Stdout, "Response from `IdentityAPI.ExtendSession`: %v\n", resp)
}
