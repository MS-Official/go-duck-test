package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Region struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  RegionName string `bson:"regionName"  json:"regionName"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
CountryID *uint `gorm:"column:country_id;index" bson:"country_id" json:"countryId"`
Country *Country `gorm:"foreignKey:CountryID" json:"country,omitempty" bson:"-"`

}

func (Region) TableName() string {
    return "region"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Region) BeforeSave(tx *gorm.DB) (err error) {
    // Sync OneToOne: Country
    if e.Country != nil {
        idVal := e.Country.ID
        e.CountryID = &idVal
            }
        return nil
}


