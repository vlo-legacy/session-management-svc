package server

import common_constant "server/internal/server/common"

func (app *ServerApp) StartBackgroundService() {
	app.logger.Info("Starting background services...")

	go func() {
		defer func() {
			if r := recover(); r != nil {
				app.logger.Errorf("LoginAppEventConsumer panic recovered: %v", r)
			}
		}()

		err := app.serviceContainer.GetLoginAppEventConsumer().StartConsuming(
			common_constant.KAFKA_TOPIC_LAUNCH_APP_ACTION,
			common_constant.KAFKA_CONSUMER_GROUP_LAUNCH_APP_ACTION,
		)

		if err != nil {
			app.logger.Errorf("LoginAppEventConsumer error: %v", err)
		}
	}()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				app.logger.Errorf("LogoutAppEventConsumer panic recovered: %v", r)
			}
		}()

		err := app.serviceContainer.GetLogoutAppEventConsumer().StartConsuming(
			common_constant.KAFKA_TOPIC_LOGOUT_APP_ACTION,
			common_constant.KAFKA_CONSUMER_GROUP_LOGOUT_APP_ACTION,
		)

		if err != nil {
			app.logger.Errorf("LogoutAppEventConsumer error: %v", err)
		}
	}()

}
