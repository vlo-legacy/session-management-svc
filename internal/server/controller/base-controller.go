package controller

import (
	"encoding/json"
	"net/http"
	common_constant "server/internal/server/common"
	func_helper "server/internal/server/common/func/helper"

	"github.com/go-playground/validator/v10"
)

var validate = validator.New()

type Route struct {
	Path            string
	HandlerMappings []HandlerMapping
}

type HandlerMapping struct {
	Method  string
	Handler http.HandlerFunc
}

func RegisterRoute(mux *http.ServeMux, routes []Route) {
	for _, route := range routes {
		mux.HandleFunc(route.Path, func(w http.ResponseWriter, r *http.Request) {
			for _, handlerMapping := range route.HandlerMappings {
				if r.Method == handlerMapping.Method {
					handlerMapping.Handler.ServeHTTP(w, r)
					return
				}
			}

			SendErrorResponse(w, http.StatusMethodNotAllowed, map[string]string{
				"message_code": "METHOD_NOT_ALLOWED",
				"message":      "Method not allowed for this endpoint",
			})
		})
	}
}

func SendSuccessResponse(w http.ResponseWriter, status int, data any, resultMetadata any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"data":           data,
		"resultMetadata": resultMetadata,
	})
}

func SendErrorResponse(w http.ResponseWriter, status int, errors map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"status": status,
		"errors": errors,
	})
}

func SendErrorInvalidBodyRequest(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	json.NewEncoder(w).Encode(map[string]any{
		"status":      http.StatusBadRequest,
		"messageCode": common_constant.INVALID_REQUEST_BODY_CODE,
		"message":     common_constant.INVALID_REQUEST_BODY_MSG,
	})
}

func ValidateStruct(w http.ResponseWriter, data any) bool {
	if err := validate.Struct(data); err != nil {
		if _, ok := err.(*validator.InvalidValidationError); ok {
			SendErrorInvalidBodyRequest(w)
			return false
		}
		errors := make(map[string]string)
		for _, fieldErr := range err.(validator.ValidationErrors) {
			errors[func_helper.DecapitalizeFirst(fieldErr.Field())] = fieldErr.Tag()
		}
		SendErrorResponse(w, http.StatusBadRequest, errors)
		return false
	}
	return true
}

func GetHeaders(keys []string, r *http.Request) map[string]string {
	headers := make(map[string]string)
	for _, key := range keys {
		if value := r.Header.Get(key); value != "" {
			headers[key] = value
		}
	}
	return headers
}
