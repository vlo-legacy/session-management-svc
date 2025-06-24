package kafka

import (
	"context"
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"

	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
)

type KafkaService struct {
	appConfig *common_config.AppConfig
	ctx       context.Context
	logger    *logrus.Logger
	Brokers   []string
}

func NewKafkaService(app common_interface.IApp) *KafkaService {
	return &KafkaService{
		appConfig: app.GetConfig(),
		ctx:       context.Background(),
		Brokers:   app.GetConfig().KafkaBrokers,
		logger:    app.GetLogger(),
	}
}

func (k *KafkaService) WriteMessage(message string, topic string) error {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  k.Brokers,
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	})

	defer writer.Close()

	err := writer.WriteMessages(k.ctx, kafka.Message{
		Key:   []byte("partition_1"),
		Value: []byte(message),
	})

	if err != nil {
		return err
	}
	return nil
}

func (k *KafkaService) ReadMessages(topic string, groupID string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     k.Brokers,
		Topic:       topic,
		GroupID:     groupID,
		StartOffset: kafka.LastOffset,
		MinBytes:    1e3,  // 1KB
		MaxBytes:    10e6, // 10MB
	})

	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(k.ctx)
		if err != nil {
			k.logger.Printf("Error reading message: %v\n", err)
			continue
		}
		k.logger.Printf("🔔 Received message: key=%s value=%s\n", string(msg.Key), string(msg.Value))
	}
}
