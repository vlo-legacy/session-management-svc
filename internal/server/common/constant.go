package common_constant

const (
	REGISTRATION_OTP_TYPE = 1
	LOGIN_OTP_TYPE        = 2

	//error codes
	INVALID_REQUEST_BODY_CODE = "INVALID_REQUEST_BODY"

	//error messages
	INVALID_REQUEST_BODY_MSG = "Invalid request body"

	//Kafka topics
	KAFKA_TOPIC_LAUNCH_APP_ACTION = "analysis.action.launch-app"

	//Kafka consumer group IDs
	KAFKA_CONSUMER_GROUP_LAUNCH_APP_ACTION = "analysis.action.launch-app.consumer_group"
)
