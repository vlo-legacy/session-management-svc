package controller

import (
	"net/http"
	common_interface "server/internal/server/common/interface"
)

type TestController struct {
	app common_interface.IApp
}

func NewTestController(app common_interface.IApp) *TestController {
	return &TestController{
		app: app,
	}
}

func (c *TestController) RegisterRoutes(mux *http.ServeMux) {
	RegisterRoute(mux, []Route{
		{
			Path: "/v1/test",
			HandlerMappings: []HandlerMapping{
				{
					Method:  http.MethodGet,
					Handler: c.HandleTest,
				},
			},
		},
	})
}

func (c *TestController) HandleTest(w http.ResponseWriter, r *http.Request) {
	SendSuccessResponse(w, http.StatusOK, "Test successful", nil)
}
