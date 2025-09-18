package kafka

import (
	"context"
	"encoding/json"
	"errors"
	common_config "server/internal/server/common/config"
	common_dto_api "server/internal/server/common/dto/api"
	common_interface "server/internal/server/common/interface"
	"sync"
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
	workerWg     *sync.WaitGroup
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
		workerWg:     &sync.WaitGroup{},
	}
}

func (c *LoginAppEventConsumer) StartConsuming(topic string, groupID string) error {
	c.logger.Infof("Starting consumer for topic: %s, groupID: %s, brokers: %v", topic, groupID, c.brokers)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:          c.brokers,
		Topic:            topic,
		GroupID:          groupID,
		MinBytes:         1e3,  // 1KB
		MaxBytes:         10e6, // 10MB
		ReadBatchTimeout: 10 * time.Second,
		MaxWait:          10 * time.Second,
		QueueCapacity:    100,
		StartOffset:      kafka.LastOffset,
		ErrorLogger: kafka.LoggerFunc(func(msg string, args ...interface{}) {
			c.logger.Errorf("Kafka error: "+msg, args...)
		}),
	})

	defer func() {
		close(c.messageChan)
		c.workerWg.Wait()
		reader.Close()
	}()

	// go func() {
	// 	ticker := time.NewTicker(1 * time.Second)
	// 	defer ticker.Stop()
	// 	for {
	// 		select {
	// 		case <-ticker.C:
	// 			stats := reader.Stats()
	// 			c.logger.Infof("Consumer stats - Messages: %d, Bytes: %d, Rebalances: %d",
	// 				stats.Messages, stats.Bytes, stats.Rebalances)
	// 		case <-c.ctx.Done():
	// 			return
	// 		}
	// 	}
	// }()

	for i := 0; i < c.workerCount; i++ {
		c.workerWg.Add(1)
		go c.messageWorker(reader)
	}

	for {
		select {
		case <-c.ctx.Done():
			c.logger.Infof("%v shutting down due to context cancellation", c.consumerName)
			close(c.messageChan)
			return c.ctx.Err()
		default:
			msg, err := reader.FetchMessage(c.ctx)
			c.logger.Info("Fetching message from Kafka")
			if err != nil {
				if c.ctx.Err() != nil {
					c.logger.Infof("%v context cancelled: %v", c.consumerName, c.ctx.Err())
					close(c.messageChan)
					return c.ctx.Err()
				}
				c.logger.Errorf("%v read message error: %v", c.consumerName, err)
				continue
			}

			c.logger.Infof("✅ MESSAGE RECEIVED! Topic: %s, Partition: %d, Offset: %d, Size: %d bytes",
				msg.Topic, msg.Partition, msg.Offset, len(msg.Value))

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

func (c *LoginAppEventConsumer) messageWorker(reader *kafka.Reader) {
	defer c.workerWg.Done()
	c.logger.Infof("%v-message worker started", c.consumerName)
	for msg := range c.messageChan {
		// Process message with error recovery
		startTime := time.Now()
		func() {
			defer func() {
				if r := recover(); r != nil {
					c.logger.Errorf("Message processing panic recovered: %v", r)
					c.logger.Warnf("%v-message processing failed for key: %s, value: %s", c.consumerName, msg.Key, string(msg.Value))
				}
			}()
			if err := c.handler(msg); err != nil {
				c.logger.Errorf("%v-message processing error for key: %s, value: %s, error: %v", c.consumerName, msg.Key, string(msg.Value), err)
			} else {
				if err = reader.CommitMessages(c.ctx, msg); err != nil {
					c.logger.Errorf("%v commit message-%v error: %v", c.consumerName, msg.Key, err)
				}
			}
		}()
		c.logger.Infof("%v-message processed in %v", c.consumerName, time.Since(startTime))
	}
}

func (c *LoginAppEventConsumer) handler(msg kafka.Message) error {
	var launchAppActionDTO common_dto_api.LaunchAppActionDTO
	if err := json.Unmarshal(msg.Value, &launchAppActionDTO); err != nil {
		return err
	}

	// Add validation
	if launchAppActionDTO.SessionId == "" || launchAppActionDTO.IdentityId == "" {
		return errors.New("invalid message: missing SessionId or IdentityId")
	}

	oryClient := c.app.GetServiceContainer().GetOryClient()
	// resp, r, err := c.oryClient.GetAPIClient().IdentityAPI.ExtendSession(c.ctx, launchAppActionDTO.SessionId).Execute()
	err := oryClient.ExtendSessionCustom(launchAppActionDTO.SessionId)
	if err != nil {
		c.logger.WithFields(logrus.Fields{
			"sessionId": launchAppActionDTO.SessionId,
			"error":     err.Error(),
		}).Errorf("Error when calling ExpandSessionCustom: %v", err)
		return err
	}

	// response from `ExtendSession`: Session
	c.logger.Infof("Session extended successfully: %v", launchAppActionDTO.SessionId)

	return nil
}

func (c *LoginAppEventConsumer) Close() error {
	c.logger.Infof("Closing %v consumer", c.consumerName)

	// Close the message channel to stop workers
	close(c.messageChan)
	if c.ctx.Err() != nil {
		return c.ctx.Err()
	}

	return nil
}
