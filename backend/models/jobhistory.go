package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type JobHistory struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  StartDate time.Time `bson:"startDate"  json:"startDate"`
  EndDate time.Time `bson:"endDate"  json:"endDate"`
  Language Language `bson:"language"  json:"language"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
JobID *uint `gorm:"column:job_id;index" bson:"job_id" json:"jobId"`
Job *Job `gorm:"foreignKey:JobID" json:"job,omitempty" bson:"-"`

DepartmentID *uint `gorm:"column:department_id;index" bson:"department_id" json:"departmentId"`
Department *Department `gorm:"foreignKey:DepartmentID" json:"department,omitempty" bson:"-"`

EmployeeID *uint `gorm:"column:employee_id;index" bson:"employee_id" json:"employeeId"`
Employee *Employee `gorm:"foreignKey:EmployeeID" json:"employee,omitempty" bson:"-"`

}

func (JobHistory) TableName() string {
    return "jobhistory"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *JobHistory) BeforeSave(tx *gorm.DB) (err error) {
    // Sync ManyToOne: Job
    if e.Job != nil {
        idVal := e.Job.ID
        e.JobID = &idVal
            }
    // Sync ManyToOne: Department
    if e.Department != nil {
        idVal := e.Department.ID
        e.DepartmentID = &idVal
            }
    // Sync ManyToOne: Employee
    if e.Employee != nil {
        idVal := e.Employee.ID
        e.EmployeeID = &idVal
            }
    return nil
}


