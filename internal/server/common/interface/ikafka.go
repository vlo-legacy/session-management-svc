package common_interface

import (
	"github.com/segmentio/kafka-go"
)

type KafkaMessageHandlerFunc func(message kafka.Message)

type IKafkaService interface {
	WriteMessage(message string, topic string) error
}

type IKafkaConsumer interface {
	StartConsuming(topic string, groupID string) error
}
