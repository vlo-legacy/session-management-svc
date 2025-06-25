package common_constant

const (
	REGISTRATION_OTP_TYPE = 1
	LOGIN_OTP_TYPE        = 2

	//error codes
	INVALID_REQUEST_BODY_CODE = "INVALID_REQUEST_BODY"

	//error messages
	INVALID_REQUEST_BODY_MSG = "Invalid request body"

	//Kafka topics
	KAFKA_TOPIC_LOGIN_APP_ACTION = "vlo_analysis.app.login.events"

	//Kafka consumer group IDs
	KAFKA_CONSUMER_GROUP_LOGIN_APP_ACTION = "vlo_analysis.login_app_action.consumer_group" // Ensure this is unique across your application
)
