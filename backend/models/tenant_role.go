
package models

type TenantRole struct {
	ID          uint    `gorm:"primaryKey" json:"id"`
	TenantID    string  `json:"tenantId" gorm:"not null;index;uniqueIndex:idx_tenant_role_db"`
	RoleName    string  `json:"roleName" gorm:"not null;index;uniqueIndex:idx_tenant_role_db"`
	DBName      string  `json:"dbName" gorm:"not null;uniqueIndex:idx_tenant_role_db"`
	MongoDBName string  `json:"mongoDbName"`
    IsPrimary   bool    `json:"isPrimary" gorm:"default:false"`
}
