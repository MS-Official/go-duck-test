package models

import (
	"fmt"
	"gorm.io/gorm"
"time"
)

var _ = fmt.Sprintf

type Task struct {
ID uint `gorm:"primaryKey;column:id" json:"id" bson:"_id,omitempty"`

  Title string `bson:"title"  json:"title"`
  Description string `bson:"description"  json:"description"`
CreatedAt time.Time `gorm:"autoCreateTime;column:created_at" bson:"created_at" json:"createdAt"`
UpdatedAt time.Time `gorm:"autoUpdateTime;column:updated_at" bson:"updated_at" json:"updatedAt"`
JobID *uint `gorm:"column:job_id;index" bson:"job_id" json:"jobId"`
Job *Job `gorm:"foreignKey:JobID" json:"job,omitempty" bson:"-"`

}

func (Task) TableName() string {
    return "task"
}

// Removed AfterFind hook: this ensures eager=false returns only the ID field via JSON, avoiding partial nested objects.

// BeforeSave Hook: Synchronizes nested JSON IDs back into the flat foreign keys
func (e *Task) BeforeSave(tx *gorm.DB) (err error) {
    // Sync OneToMany: Job
    if e.Job != nil {
        idVal := e.Job.ID
        e.JobID = &idVal
            }
    return nil
}


