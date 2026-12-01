package models

import "time"

// PolicyEffect is the outcome a matching AccessPolicy produces.
type PolicyEffect string

const (
	PolicyEffectAllow PolicyEffect = "ALLOW"
	PolicyEffectDeny  PolicyEffect = "DENY"
)

// AccessPolicy is a single authorization rule evaluated against every request.
//
// Endpoint, Method and RealmRole all accept "*" as a wildcard. UserID is an
// optional override that pins a rule to one Keycloak subject.
type AccessPolicy struct {
	ID        uint64 `gorm:"primaryKey" json:"id"`
	Endpoint  string `gorm:"size:512;not null" json:"endpoint"`
	Method    string `gorm:"size:16;not null;default:'*'" json:"method"`
	RealmRole string `gorm:"column:realm_role;size:255;not null;default:'*'" json:"realmRole"`

	// UserID pins this rule to a single Keycloak subject (the "sub" claim).
	// Empty means the rule applies to whoever matches RealmRole.
	UserID string `gorm:"column:user_id;size:255" json:"userId,omitempty"`

	Effect PolicyEffect `gorm:"size:8;not null" json:"effect"`

	// Priority is an explicit escape hatch that outranks the automatic
	// specificity scoring. Leave it at 0 unless you need to break a tie by hand.
	Priority int `gorm:"not null;default:0" json:"priority"`

	Description string `json:"description,omitempty"`
	IsActive    bool   `gorm:"not null;default:true" json:"isActive"`

	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func (AccessPolicy) TableName() string {
	return "access_policies"
}
