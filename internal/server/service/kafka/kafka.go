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
