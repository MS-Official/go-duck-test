package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Country struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  CountryName string `bson:"countryName"  json:"countryName"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
Region *Region `gorm:"foreignKey:CountryID" json:"region,omitempty" bson:"-"`

LocationID *uint `gorm:"column:location_id;index" bson:"location_id" json:"locationId"`
Location *Location `gorm:"foreignKey:LocationID" json:"location,omitempty" bson:"-"`

}

func (Country) TableName() string {
    return "country"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Country) BeforeSave(tx *gorm.DB) (err error) {
        // Sync OneToOne: Location
    if e.Location != nil {
        idVal := e.Location.ID
        e.LocationID = &idVal
            }
        return nil
}


