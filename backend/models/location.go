package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Location struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  StreetAddress string `bson:"streetAddress"  json:"streetAddress"`
  PostalCode string `bson:"postalCode"  json:"postalCode"`
  City string `bson:"city"  json:"city"`
  StateProvince string `bson:"stateProvince"  json:"stateProvince"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
Country *Country `gorm:"foreignKey:LocationID" json:"country,omitempty" bson:"-"`

DepartmentID *uint `gorm:"column:department_id;index" bson:"department_id" json:"departmentId"`
Department *Department `gorm:"foreignKey:DepartmentID" json:"department,omitempty" bson:"-"`

}

func (Location) TableName() string {
    return "location"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Location) BeforeSave(tx *gorm.DB) (err error) {
        // Sync OneToOne: Department
    if e.Department != nil {
        idVal := e.Department.ID
        e.DepartmentID = &idVal
            }
        return nil
}


