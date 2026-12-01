package service

import (
	"context"
	"strings"
	"strconv"
	"regexp"
	"fmt"
	pb "go-duck-hybrid-test/api/v1"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/internal/repository"
	"go-duck-hybrid-test/messaging"
	"go-duck-hybrid-test/models"
	"gorm.io/gorm"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type LocationService struct {
	pb.UnimplementedLocationServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")

func NewLocationService(repo *repository.Repository) *LocationService {
	return &LocationService{repo: repo}
}

func (s *LocationService) CreateLocation(ctx context.Context, req *pb.CreateLocationRequest) (*pb.LocationReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.Location)

	entity := &models.Location{
		StreetAddress: req.StreetAddress,
				PostalCode: req.PostalCode,
				City: req.City,
				StateProvince: req.StateProvince,
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapLocationToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "Location", pbEntity, nil)
		}
	}

	return &pb.LocationReply{
		FederatedData: federatedData,
	}, nil
}

func (s *LocationService) GetLocation(ctx context.Context, req *pb.GetLocationRequest) (*pb.LocationReply, error) {
	federatedData := make(map[string]*pb.Location)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.Location
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapLocationToPb(&entity)
		}
	}

	return &pb.LocationReply{
		FederatedData: federatedData,
	}, nil
}

func (s *LocationService) UpdateLocation(ctx context.Context, req *pb.UpdateLocationRequest) (*pb.LocationReply, error) {
	federatedData := make(map[string]*pb.Location)

	var entity models.Location
	entity.StreetAddress = req.StreetAddress
		entity.PostalCode = req.PostalCode
		entity.City = req.City
		entity.StateProvince = req.StateProvince
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.Location{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapLocationToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "Location", pbEntity, nil)
		}
	}

	return &pb.LocationReply{
		FederatedData: federatedData,
	}, nil
}

func (s *LocationService) DeleteLocation(ctx context.Context, req *pb.DeleteLocationRequest) (*pb.DeleteLocationReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.Location{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Location", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteLocationReply{Message: "Delete completed"}, nil
}

func (s *LocationService) ListLocation(ctx context.Context, req *pb.ListLocationRequest) (*pb.ListLocationReply, error) {
	federatedResults := make(map[string]*pb.LocationList)
	var total int64

	var matchFirstCap = regexp.MustCompile("(.)([A-Z][a-z]+)")
	var matchAllCap   = regexp.MustCompile("([a-z0-9])([A-Z])")

	applyFilters := func(query *gorm.DB) *gorm.DB {
		if req.Filters != nil {
			for k, val := range req.Filters {
				fieldName := k
				operator := "equals"
				if idx := strings.LastIndex(k, "."); idx != -1 {
					operator = k[idx+1:]
					fieldName = k[:idx]
				}
				
				snake := matchFirstCap.ReplaceAllString(fieldName, "${1}_${2}")
				snake = matchAllCap.ReplaceAllString(snake, "${1}_${2}")
				dbField := strings.ToLower(snake)

				switch operator {
				case "equals":
					query = query.Where(dbField+" = ?", val)
				case "notEquals":
					query = query.Where(dbField+" != ?", val)
				case "greaterThan":
					query = query.Where(dbField+" > ?", val)
				case "lessThan":
					query = query.Where(dbField+" < ?", val)
				case "greaterThanOrEqual":
					query = query.Where(dbField+" >= ?", val)
				case "lessThanOrEqual":
					query = query.Where(dbField+" <= ?", val)
				case "contains":
					query = query.Where(dbField+" ILIKE ?", "%"+val+"%")
				case "doesNotContain":
					query = query.Where(dbField+" NOT ILIKE ?", "%"+val+"%")
				case "in":
					query = query.Where(dbField+" IN ?", strings.Split(val, ","))
				case "notIn":
					query = query.Where(dbField+" NOT IN ?", strings.Split(val, ","))
				case "specified":
					if val == "true" {
						query = query.Where(dbField+" IS NOT NULL")
					} else {
						query = query.Where(dbField+" IS NULL")
					}
				default:
					query = query.Where(dbField+" = ?", val)
				}
			}
		}
		return query
	}

	page := req.Page
	if page < 0 {
		page = 0
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = 20
	}
	offset := page * pageSize

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var results []models.Location
		query := db.WithContext(ctx).Model(&models.Location{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.Location, len(results))
			for i, r := range results {
				items[i] = mapLocationToPb(&r)
			}
			federatedResults["tenant"] = &pb.LocationList{Items: items}
		}
	}
	
	return &pb.ListLocationReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapLocationToPb(m *models.Location) *pb.Location {
	return &pb.Location{
		Id: uint64(m.ID),
		StreetAddress: m.StreetAddress,
				PostalCode: m.PostalCode,
				City: m.City,
				StateProvince: m.StateProvince,
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
