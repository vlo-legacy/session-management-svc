package ory_client

import (
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"

	client "github.com/ory/client-go"
)

type OryClient struct {
	appConfig           *common_config.AppConfig
	clientConfiguration *client.Configuration
	apiClient           *client.APIClient
}

func NewOryClient(app common_interface.IApp) *OryClient {
	appConfig := app.GetConfig()
	configuration := client.NewConfiguration()
	configuration.Servers = client.ServerConfigurations{
		{
			URL: appConfig.ORYKratosAdminURL,
		},
	}

	return &OryClient{
		appConfig:           appConfig,
		clientConfiguration: configuration,
		apiClient:           client.NewAPIClient(configuration),
	}
}

func (c *OryClient) GetAPIClient() *client.APIClient {
	return c.apiClient
}
