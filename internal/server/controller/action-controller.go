package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	common_constant "server/internal/server/common"
	common_dto_api "server/internal/server/common/dto/api"
	common_interface "server/internal/server/common/interface"
)

type ActionController struct {
	app          common_interface.IApp
	kafkaService common_interface.IKafkaService
}

func NewActionController(app common_interface.IApp) *ActionController {
	return &ActionController{
		app:          app,
		kafkaService: app.GetServiceContainer().GetKafkaService(),
	}
}

func (c *ActionController) RegisterRoutes(mux *http.ServeMux) {
	RegisterRoute(mux, []Route{
		{
			Path: "/v1/action",
			HandlerMappings: []HandlerMapping{
				{
					Method:  http.MethodPost,
					Handler: c.AddAction,
				},
			},
		},
	})
}

func (c *ActionController) AddAction(w http.ResponseWriter, r *http.Request) {
	var launchAppActionDTO common_dto_api.LaunchAppActionDTO
	headers := GetHeaders([]string{"X-Identity-Id", "X-Device-Id"}, r)

	if err := json.NewDecoder(r.Body).Decode(&launchAppActionDTO); err != nil {
		SendErrorInvalidBodyRequest(w)
		return
	}

	if !ValidateStruct(w, launchAppActionDTO) {
		return
	}

	launchAppActionDTO.DeviceId = headers["X-Device-Id"]
	launchAppActionDTO.IdentityId = headers["X-Identity-Id"]

	message, err := json.Marshal(launchAppActionDTO)
	if err != nil {
		SendErrorInvalidBodyRequest(w)
		return
	}

	err = c.kafkaService.WriteMessage(string(message), common_constant.KAFKA_TOPIC_LAUNCH_APP_ACTION)
	if err != nil {
		fmt.Println("Error writing message to Kafka:", err)
		SendErrorResponse(w, http.StatusInternalServerError, map[string]string{
			"message_code": "KAFKA_WRITE_ERROR",
			"message":      "Failed to write message to Kafka",
		})
		return
	}

	SendSuccessResponse(w, http.StatusOK, nil, nil)
}
