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

type TaskService struct {
	pb.UnimplementedTaskServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")

func NewTaskService(repo *repository.Repository) *TaskService {
	return &TaskService{repo: repo}
}

func (s *TaskService) CreateTask(ctx context.Context, req *pb.CreateTaskRequest) (*pb.TaskReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.Task)

	entity := &models.Task{
		Title: req.Title,
				Description: req.Description,
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapTaskToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "Task", pbEntity, nil)
		}
	}

	return &pb.TaskReply{
		FederatedData: federatedData,
	}, nil
}

func (s *TaskService) GetTask(ctx context.Context, req *pb.GetTaskRequest) (*pb.TaskReply, error) {
	federatedData := make(map[string]*pb.Task)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.Task
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapTaskToPb(&entity)
		}
	}

	return &pb.TaskReply{
		FederatedData: federatedData,
	}, nil
}

func (s *TaskService) UpdateTask(ctx context.Context, req *pb.UpdateTaskRequest) (*pb.TaskReply, error) {
	federatedData := make(map[string]*pb.Task)

	var entity models.Task
	entity.Title = req.Title
		entity.Description = req.Description
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.Task{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapTaskToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "Task", pbEntity, nil)
		}
	}

	return &pb.TaskReply{
		FederatedData: federatedData,
	}, nil
}

func (s *TaskService) DeleteTask(ctx context.Context, req *pb.DeleteTaskRequest) (*pb.DeleteTaskReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.Task{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Task", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteTaskReply{Message: "Delete completed"}, nil
}

func (s *TaskService) ListTask(ctx context.Context, req *pb.ListTaskRequest) (*pb.ListTaskReply, error) {
	federatedResults := make(map[string]*pb.TaskList)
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
		var results []models.Task
		query := db.WithContext(ctx).Model(&models.Task{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.Task, len(results))
			for i, r := range results {
				items[i] = mapTaskToPb(&r)
			}
			federatedResults["tenant"] = &pb.TaskList{Items: items}
		}
	}
	
	return &pb.ListTaskReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapTaskToPb(m *models.Task) *pb.Task {
	return &pb.Task{
		Id: uint64(m.ID),
		Title: m.Title,
				Description: m.Description,
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
