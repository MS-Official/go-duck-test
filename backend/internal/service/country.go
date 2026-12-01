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

type CountryService struct {
	pb.UnimplementedCountryServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")

func NewCountryService(repo *repository.Repository) *CountryService {
	return &CountryService{repo: repo}
}

func (s *CountryService) CreateCountry(ctx context.Context, req *pb.CreateCountryRequest) (*pb.CountryReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.Country)

	entity := &models.Country{
		CountryName: req.CountryName,
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapCountryToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "Country", pbEntity, nil)
		}
	}

	return &pb.CountryReply{
		FederatedData: federatedData,
	}, nil
}

func (s *CountryService) GetCountry(ctx context.Context, req *pb.GetCountryRequest) (*pb.CountryReply, error) {
	federatedData := make(map[string]*pb.Country)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.Country
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapCountryToPb(&entity)
		}
	}

	return &pb.CountryReply{
		FederatedData: federatedData,
	}, nil
}

func (s *CountryService) UpdateCountry(ctx context.Context, req *pb.UpdateCountryRequest) (*pb.CountryReply, error) {
	federatedData := make(map[string]*pb.Country)

	var entity models.Country
	entity.CountryName = req.CountryName
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.Country{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapCountryToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "Country", pbEntity, nil)
		}
	}

	return &pb.CountryReply{
		FederatedData: federatedData,
	}, nil
}

func (s *CountryService) DeleteCountry(ctx context.Context, req *pb.DeleteCountryRequest) (*pb.DeleteCountryReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.Country{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Country", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteCountryReply{Message: "Delete completed"}, nil
}

func (s *CountryService) ListCountry(ctx context.Context, req *pb.ListCountryRequest) (*pb.ListCountryReply, error) {
	federatedResults := make(map[string]*pb.CountryList)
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
		var results []models.Country
		query := db.WithContext(ctx).Model(&models.Country{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.Country, len(results))
			for i, r := range results {
				items[i] = mapCountryToPb(&r)
			}
			federatedResults["tenant"] = &pb.CountryList{Items: items}
		}
	}
	
	return &pb.ListCountryReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapCountryToPb(m *models.Country) *pb.Country {
	return &pb.Country{
		Id: uint64(m.ID),
		CountryName: m.CountryName,
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
