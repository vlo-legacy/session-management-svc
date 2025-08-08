package common_constant

const (
	REGISTRATION_OTP_TYPE = 1
	LOGIN_OTP_TYPE        = 2

	//error codes
	INVALID_REQUEST_BODY_CODE = "INVALID_REQUEST_BODY"

	//error messages
	INVALID_REQUEST_BODY_MSG = "Invalid request body"

	//Kafka topics
	KAFKA_TOPIC_LAUNCH_APP_ACTION     = "analysis.action.launch-app"
	KAFKA_TOPIC_LOGOUT_APP_ACTION     = "kratos.user.logout"
	KAFKA_TOPIC_DELETE_ACCOUNT_ACTION = "user.account.deleted"

	//Kafka consumer group IDs
	KAFKA_CONSUMER_GROUP_LAUNCH_APP_ACTION     = "session-management.action.launch-app.consumer_group"
	KAFKA_CONSUMER_GROUP_LOGOUT_APP_ACTION     = "session-management.action.logout.consumer_group"
	KAFKA_CONSUMER_GROUP_DELETE_ACCOUNT_ACTION = "session-management.action.delete-account.consumer_group"

	//Redis Prefixes Keys
	VLO_SESSION_TOKEN_KEY_PREFIX = "vlo:session_token:"
)
