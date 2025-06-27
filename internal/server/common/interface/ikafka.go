package common_interface

import (
	"github.com/segmentio/kafka-go"
)

type KafkaMessageHandlerFunc func(message kafka.Message)

type IKafkaService interface {
	WriteMessage(key string, message string, topic string)
}

type IKafkaConsumer interface {
	StartConsuming(topic string, groupID string, partition int32) error
}
