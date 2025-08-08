package common_dto_kafka

type DeleteAccountEventDTO struct {
	SessionToken string `json:"sessionToken"`
	IdentityID   string `json:"identityId"`
}
