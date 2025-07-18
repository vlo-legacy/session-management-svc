package ory_client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	common_config "server/internal/server/common/config"
	common_interface "server/internal/server/common/interface"

	client "github.com/ory/client-go"
	"github.com/sirupsen/logrus"
)

type OryClient struct {
	appConfig           *common_config.AppConfig
	clientConfiguration *client.Configuration
	apiClient           *client.APIClient
	logger              *logrus.Logger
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
		logger:              app.GetLogger(),
	}
}

func (c *OryClient) GetAPIClient() *client.APIClient {
	return c.apiClient
}

func (c *OryClient) ExtendSessionCustom(sessionId string) error {
	url := fmt.Sprintf("%s/admin/sessions/%s/extend-custom", c.appConfig.ORYKratosAdminURL, sessionId)
	reqBody := map[string]string{
		"extend_by": c.appConfig.SpanSessionExpand,
	}

	c.logger.WithFields(logrus.Fields{
		"method": "PATCH",
		"url":    url,
		"body":   reqBody,
	}).Info("Extending session")

	jsonBody, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	req, err := http.NewRequest("PATCH", url, bytes.NewBuffer(jsonBody))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")

	httpClient := &http.Client{}
	resp, err := httpClient.Do(req)

	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("failed to expand session: %s", resp.Status)
	}

	return nil
}
