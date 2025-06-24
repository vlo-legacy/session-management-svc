package common_enum

type ActionType int32

const (
	ActionTypeUnknown ActionType = iota
	ActionTypeLaunchApp
)

var actionTypeName = map[ActionType]string{
	ActionTypeUnknown:   "Unknown",
	ActionTypeLaunchApp: "LaunchApp",
}

func (a ActionType) String() string {
	if name, ok := actionTypeName[a]; ok {
		return name
	}
	return "Unknown"
}
