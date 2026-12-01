package service

import (
	"context"
	"strings"
	"strconv"
	"regexp"
	"fmt"
	"time"
	pb "go-duck-hybrid-test/api/v1"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/internal/repository"
	"go-duck-hybrid-test/messaging"
	"go-duck-hybrid-test/models"
	"gorm.io/gorm"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type EmployeeService struct {
	pb.UnimplementedEmployeeServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")
var _ = time.Time{}

func NewEmployeeService(repo *repository.Repository) *EmployeeService {
	return &EmployeeService{repo: repo}
}

func (s *EmployeeService) CreateEmployee(ctx context.Context, req *pb.CreateEmployeeRequest) (*pb.EmployeeReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.Employee)

	entity := &models.Employee{
		FirstName: req.FirstName,
				LastName: req.LastName,
				Email: req.Email,
				PhoneNumber: req.PhoneNumber,
				HireDate: parseInstant(req.HireDate),
		Salary: int64(req.Salary),
				CommissionPct: int64(req.CommissionPct),
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapEmployeeToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "Employee", pbEntity, nil)
		}
	}

	return &pb.EmployeeReply{
		FederatedData: federatedData,
	}, nil
}

func (s *EmployeeService) GetEmployee(ctx context.Context, req *pb.GetEmployeeRequest) (*pb.EmployeeReply, error) {
	federatedData := make(map[string]*pb.Employee)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.Employee
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapEmployeeToPb(&entity)
		}
	}

	return &pb.EmployeeReply{
		FederatedData: federatedData,
	}, nil
}

func (s *EmployeeService) UpdateEmployee(ctx context.Context, req *pb.UpdateEmployeeRequest) (*pb.EmployeeReply, error) {
	federatedData := make(map[string]*pb.Employee)

	var entity models.Employee
	entity.FirstName = req.FirstName
		entity.LastName = req.LastName
		entity.Email = req.Email
		entity.PhoneNumber = req.PhoneNumber
		entity.HireDate = parseInstant(req.HireDate)
	entity.Salary = int64(req.Salary)
		entity.CommissionPct = int64(req.CommissionPct)
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.Employee{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapEmployeeToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "Employee", pbEntity, nil)
		}
	}

	return &pb.EmployeeReply{
		FederatedData: federatedData,
	}, nil
}

func (s *EmployeeService) DeleteEmployee(ctx context.Context, req *pb.DeleteEmployeeRequest) (*pb.DeleteEmployeeReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.Employee{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Employee", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteEmployeeReply{Message: "Delete completed"}, nil
}

func (s *EmployeeService) ListEmployee(ctx context.Context, req *pb.ListEmployeeRequest) (*pb.ListEmployeeReply, error) {
	federatedResults := make(map[string]*pb.EmployeeList)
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
		var results []models.Employee
		query := db.WithContext(ctx).Model(&models.Employee{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.Employee, len(results))
			for i, r := range results {
				items[i] = mapEmployeeToPb(&r)
			}
			federatedResults["tenant"] = &pb.EmployeeList{Items: items}
		}
	}
	
	return &pb.ListEmployeeReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapEmployeeToPb(m *models.Employee) *pb.Employee {
	return &pb.Employee{
		Id: uint64(m.ID),
		FirstName: m.FirstName,
				LastName: m.LastName,
				Email: m.Email,
				PhoneNumber: m.PhoneNumber,
				HireDate: m.HireDate.Format(time.RFC3339),
		Salary: int64(m.Salary),
				CommissionPct: int64(m.CommissionPct),
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
