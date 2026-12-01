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

type DepartmentService struct {
	pb.UnimplementedDepartmentServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")

func NewDepartmentService(repo *repository.Repository) *DepartmentService {
	return &DepartmentService{repo: repo}
}

func (s *DepartmentService) CreateDepartment(ctx context.Context, req *pb.CreateDepartmentRequest) (*pb.DepartmentReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.Department)

	entity := &models.Department{
		DepartmentName: req.DepartmentName,
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapDepartmentToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "Department", pbEntity, nil)
		}
	}

	return &pb.DepartmentReply{
		FederatedData: federatedData,
	}, nil
}

func (s *DepartmentService) GetDepartment(ctx context.Context, req *pb.GetDepartmentRequest) (*pb.DepartmentReply, error) {
	federatedData := make(map[string]*pb.Department)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.Department
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapDepartmentToPb(&entity)
		}
	}

	return &pb.DepartmentReply{
		FederatedData: federatedData,
	}, nil
}

func (s *DepartmentService) UpdateDepartment(ctx context.Context, req *pb.UpdateDepartmentRequest) (*pb.DepartmentReply, error) {
	federatedData := make(map[string]*pb.Department)

	var entity models.Department
	entity.DepartmentName = req.DepartmentName
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.Department{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapDepartmentToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "Department", pbEntity, nil)
		}
	}

	return &pb.DepartmentReply{
		FederatedData: federatedData,
	}, nil
}

func (s *DepartmentService) DeleteDepartment(ctx context.Context, req *pb.DeleteDepartmentRequest) (*pb.DeleteDepartmentReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.Department{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Department", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteDepartmentReply{Message: "Delete completed"}, nil
}

func (s *DepartmentService) ListDepartment(ctx context.Context, req *pb.ListDepartmentRequest) (*pb.ListDepartmentReply, error) {
	federatedResults := make(map[string]*pb.DepartmentList)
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
		var results []models.Department
		query := db.WithContext(ctx).Model(&models.Department{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.Department, len(results))
			for i, r := range results {
				items[i] = mapDepartmentToPb(&r)
			}
			federatedResults["tenant"] = &pb.DepartmentList{Items: items}
		}
	}
	
	return &pb.ListDepartmentReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapDepartmentToPb(m *models.Department) *pb.Department {
	return &pb.Department{
		Id: uint64(m.ID),
		DepartmentName: m.DepartmentName,
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
