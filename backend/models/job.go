package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Job struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  JobTitle string `bson:"jobTitle"  json:"jobTitle"`
  MinSalary int64 `bson:"minSalary"  json:"minSalary"`
  MaxSalary int64 `bson:"maxSalary"  json:"maxSalary"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
EmployeeID *uint `gorm:"column:employee_id;index" bson:"employee_id" json:"employeeId"`
Employee *Employee `gorm:"foreignKey:EmployeeID" json:"employee,omitempty" bson:"-"`

Task []Task `gorm:"foreignKey:JobID" json:"task" bson:"task"`

JobHistories []JobHistory `gorm:"foreignKey:JobID" json:"jobHistories" bson:"jobHistories"`

}

func (Job) TableName() string {
    return "job"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Job) BeforeSave(tx *gorm.DB) (err error) {
    // Sync OneToMany: Employee
    if e.Employee != nil {
        idVal := e.Employee.ID
        e.EmployeeID = &idVal
            }
    return nil
}


