package kafka

import (
	"context"
	"encoding/json"
	common_config "server/internal/server/common/config"
	common_dto_api "server/internal/server/common/dto/api"
	common_interface "server/internal/server/common/interface"
	"time"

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
	messageChan  chan kafka.Message
	workerCount  int
}

func NewLoginAppEventConsumer(app common_interface.IApp) *LoginAppEventConsumer {
	return &LoginAppEventConsumer{
		consumerName: "LoginAppEventConsumer",
		appConfig:    app.GetConfig(),
		ctx:          app.GetContext(),
		brokers:      app.GetConfig().KafkaBrokers,
		logger:       app.GetLogger(),
		app:          app,
		messageChan:  make(chan kafka.Message, 100),
		workerCount:  5,
	}
}

func (c *LoginAppEventConsumer) StartConsuming(topic string, groupID string, partition int32) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:          c.brokers,
		Topic:            topic,
		GroupID:          groupID,
		MinBytes:         1e3,  // 1KB
		MaxBytes:         10e6, // 10MB
		ReadBatchTimeout: 10 * time.Second,
		MaxWait:          10 * time.Second,
		Partition:        int(partition),
		QueueCapacity:    100,
	})

	defer reader.Close()

	for i := 0; i < c.workerCount; i++ {
		go c.messageWorker()
	}

	for {
		select {
		case <-c.ctx.Done():
			c.logger.Infof("%v shutting down due to context cancellation", c.consumerName)
			close(c.messageChan)
			return c.ctx.Err()
		default:
			msg, err := reader.FetchMessage(c.ctx)
			if err != nil {
				if c.ctx.Err() != nil {
					c.logger.Infof("%v context cancelled: %v", c.consumerName, c.ctx.Err())
					close(c.messageChan)
					return c.ctx.Err()
				}
				c.logger.Errorf("%v read message error: %v", c.consumerName, err)
				continue
			}

			select {
			case c.messageChan <- msg:
			case <-c.ctx.Done():
				close(c.messageChan)
				return c.ctx.Err()
			}

			if err := reader.CommitMessages(c.ctx, msg); err != nil {
				c.logger.Errorf("%v commit message error: %v", c.consumerName, err)
			}
		}
	}
}

func (c *LoginAppEventConsumer) messageWorker() {
	for msg := range c.messageChan {
		// Process message with error recovery
		func() {
			defer func() {
				if r := recover(); r != nil {
					c.logger.Errorf("Message processing panic recovered: %v", r)
				}
			}()
			c.handler(msg)
		}()
	}
}

func (c *LoginAppEventConsumer) handler(msg kafka.Message) {
	var launchAppActionDTO common_dto_api.LaunchAppActionDTO
	if err := json.Unmarshal(msg.Value, &launchAppActionDTO); err != nil {
		c.logger.Errorf("Failed to decode message: %v", err)
		return
	}

	// Add validation
	if launchAppActionDTO.SessionId == "" || launchAppActionDTO.IdentityId == "" {
		c.logger.Errorf("Invalid message: missing SessionId or IdentityId")
		return
	}

	resp, r, err := c.app.GetServiceContainer().GetOryClient().GetAPIClient().IdentityAPI.ExtendSession(c.ctx, launchAppActionDTO.SessionId).Execute()
	if err != nil {
		c.logger.WithFields(logrus.Fields{
			"sessionId": launchAppActionDTO.SessionId,
			"error":     err.Error(),
		}).Errorf("Error when calling IdentityAPI.ExtendSession")

		if r != nil {
			c.logger.Debugf("Full HTTP response: %v", r)
		}
		return
	}
	// response from `ExtendSession`: Session
	c.logger.WithFields(logrus.Fields{
		"sessionId": launchAppActionDTO.SessionId,
	}).Infof("Session extended successfully: %v", resp)
}
