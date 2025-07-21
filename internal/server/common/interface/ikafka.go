package common_interface

type IKafkaService interface {
	WriteMessage(key string, message string, topic string)
	Close() error
}

type IKafkaConsumer interface {
	StartConsuming(topic string, groupID string, partition int32) error
}
