package repository

import (
	"context"
	"go.mongodb.org/mongo-driver/mongo"
	"gorm.io/gorm"
)

type Repository struct {
	DB *gorm.DB
}

func NewRepository(db *gorm.DB) *Repository {
	return &Repository{
		DB: db,
	}
}

func (r *Repository) GetDB(ctx context.Context) *gorm.DB {
	// Kratos/Gin shared context value
	if tdb, ok := ctx.Value("tenantDBConn").(*gorm.DB); ok {
		return tdb
	}
	return r.DB
}

type MongoRepository struct {
	Client *mongo.Client
}

func NewMongoRepository(client *mongo.Client) *MongoRepository {
	return &MongoRepository{
		Client: client,
	}
}

func (r *MongoRepository) GetMongoDB(ctx context.Context) *mongo.Database {
	if mdb, ok := ctx.Value("tenantMongoDB").(*mongo.Database); ok {
		return mdb
	}
	return nil
}
