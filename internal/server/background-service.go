package server

import common_constant "server/internal/server/common"

func (app *ServerApp) StartBackgroundService() {
	app.logger.Info("Starting background services...")

	StartLoginAppEventConsumer(app)
	StartLogoutAppEventConsumer(app)
	StartDeleteAccountEventConsumer(app)
}

func StartLoginAppEventConsumer(app *ServerApp) {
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
}

func StartLogoutAppEventConsumer(app *ServerApp) {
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

func StartDeleteAccountEventConsumer(app *ServerApp) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				app.logger.Errorf("DeleteAccountEventConsumer panic recovered: %v", r)
			}
		}()

		err := app.serviceContainer.GetDeleteAccountEventConsumer().StartConsuming(
			common_constant.KAFKA_TOPIC_DELETE_ACCOUNT_ACTION,
			common_constant.KAFKA_CONSUMER_GROUP_DELETE_ACCOUNT_ACTION,
		)

		if err != nil {
			app.logger.Errorf("DeleteAccountEventConsumer error: %v", err)
		}
	}()
}
