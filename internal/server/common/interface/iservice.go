package common_interface

import (
	client "github.com/ory/client-go"
)

type IOryClient interface {
	GetAPIClient() *client.APIClient // Assuming client is the Ory client package
	ExtendSessionCustom(sessionId string) error
}
