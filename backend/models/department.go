package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Department struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  DepartmentName string `bson:"departmentName"  json:"departmentName" binding:"required"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
Location *Location `gorm:"foreignKey:DepartmentID" json:"location,omitempty" bson:"-"`

Employee []Employee `gorm:"foreignKey:DepartmentID" json:"employee" bson:"employee"`

JobHistories []JobHistory `gorm:"foreignKey:DepartmentID" json:"jobHistories" bson:"jobHistories"`

}

func (Department) TableName() string {
    return "department"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Department) BeforeSave(tx *gorm.DB) (err error) {
        return nil
}


