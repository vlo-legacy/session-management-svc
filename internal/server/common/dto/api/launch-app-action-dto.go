package common_dto_api

import (
	common_enum "server/internal/server/common/enum"
)

type LaunchAppActionDTO struct {
	ActionType    common_enum.ActionType `json:"actionType" validate:"required,oneof=1"`
	DeviceModel   string                 `json:"deviceModel" validate:"required"`
	OsName        string                 `json:"osName" validate:"required"`
	OsVersion     string                 `json:"osVersion" validate:"required"`
	AppVersion    string                 `json:"appVersion" validate:"required"`
	Language      string                 `json:"language"`
	Timezone      string                 `json:"timezone"`
	NetworkType   string                 `json:"networkType"`
	Carrier       string                 `json:"carrier"`
	DeviceId      string                 `validate:"required"`
	IdentityId    string                 `validate:"required"`
	TimeRequested string                 `validate:"required"`
	SessionId     string                 `validate:"required"`
}
