package common_config

type AppConfig struct {
	HTTPPort          string
	KafkaBrokers      []string
	ORYKratosAdminURL string
	SpanSessionExpand string
	RedisHost         string
	RedisPort         string
}
