package kafka

import (
	"context"
	"fmt"
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"
	"time"

	kafka_lib "github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
)

type KafkaService struct {
	appConfig *common_config.AppConfig
	ctx       context.Context
	logger    *logrus.Logger
	Brokers   []string
	writer    *kafka_lib.Writer
	errorChan chan error
}

// KafkaError represents a structured Kafka error for centralized handling
type KafkaError struct {
	Message string
	Args    []interface{}
	Type    string // "async_write", "validation", etc.
}

func (e *KafkaError) Error() string {
	if len(e.Args) > 0 {
		return fmt.Sprintf(e.Message, e.Args...)
	}
	return e.Message
}

func NewKafkaService(app common_interface.IApp) *KafkaService {
	service := &KafkaService{
		appConfig: app.GetConfig(),
		ctx:       context.Background(),
		Brokers:   app.GetConfig().KafkaBrokers,
		logger:    app.GetLogger(),
		errorChan: make(chan error, 100),
	}
	service.writer = kafka_lib.NewWriter(kafka_lib.WriterConfig{
		Brokers:      service.Brokers,
		Topic:        "",
		Balancer:     &kafka_lib.LeastBytes{},
		BatchSize:    100,
		BatchTimeout: 5 * time.Second,
		RequiredAcks: int(kafka_lib.RequireAll),
		Async:        true,
		ErrorLogger:  kafka_lib.LoggerFunc(service.logKafkaError),
	})

	// Start error handler goroutine
	go service.handleErrors()

	return service
}

func (k *KafkaService) handleErrors() {
	for err := range k.errorChan {
		switch kafkaErr := err.(type) {
		case *KafkaError:
			k.logger.WithFields(logrus.Fields{
				"component": "kafka-writer",
				"type":      kafkaErr.Type,
				"async":     true,
			}).Errorf("Kafka error: "+kafkaErr.Message, kafkaErr.Args...)
		default:
			k.logger.WithError(err).Error("Kafka validation error")
		}
	}
}

func (k *KafkaService) WriteMessage(key string, message string, topic string) {
	go func() {
		err := k.writer.WriteMessages(k.ctx, kafka_lib.Message{
			Topic: topic,
			Key:   []byte(key),
			Value: []byte(message),
		})

		// For async writes, this will only catch immediate validation errors
		// Network/broker errors will go through ErrorLogger callback
		if err != nil {
			select {
			case k.errorChan <- err:
			default:
				k.logger.WithError(err).Error("Error channel full, dropping error")
			}
		}
	}()
}

func (k *KafkaService) logKafkaError(msg string, args ...interface{}) {
	kafkaErr := &KafkaError{
		Message: msg,
		Args:    args,
		Type:    "async_write",
	}

	select {
	case k.errorChan <- kafkaErr:
	default:
		// Fallback if channel is full - direct log to prevent error loss
		k.logger.WithFields(logrus.Fields{
			"component": "kafka-writer",
			"async":     true,
		}).Errorf("Kafka async write error (channel full): "+msg, args...)
	}
}

func (k *KafkaService) Close() error {
	return k.writer.Close()
}
