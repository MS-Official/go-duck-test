package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Employee struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  FirstName string `bson:"firstName"  json:"firstName"`
  LastName string `bson:"lastName"  json:"lastName"`
  Email string `bson:"email"  json:"email"`
  PhoneNumber string `bson:"phoneNumber"  json:"phoneNumber"`
  HireDate time.Time `bson:"hireDate"  json:"hireDate"`
  Salary int64 `bson:"salary"  json:"salary"`
  CommissionPct int64 `bson:"commissionPct"  json:"commissionPct"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
DepartmentID *uint `gorm:"column:department_id;index" bson:"department_id" json:"departmentId"`
Department *Department `gorm:"foreignKey:DepartmentID" json:"department,omitempty" bson:"-"`

Job []Job `gorm:"foreignKey:EmployeeID" json:"job" bson:"job"`

JobHistories []JobHistory `gorm:"foreignKey:EmployeeID" json:"jobHistories" bson:"jobHistories"`

}

func (Employee) TableName() string {
    return "employee"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Employee) BeforeSave(tx *gorm.DB) (err error) {
    // Sync OneToMany: Department
    if e.Department != nil {
        idVal := e.Department.ID
        e.DepartmentID = &idVal
            }
    return nil
}


