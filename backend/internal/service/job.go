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

type JobService struct {
	pb.UnimplementedJobServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")

func NewJobService(repo *repository.Repository) *JobService {
	return &JobService{repo: repo}
}

func (s *JobService) CreateJob(ctx context.Context, req *pb.CreateJobRequest) (*pb.JobReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.Job)

	entity := &models.Job{
		JobTitle: req.JobTitle,
				MinSalary: int64(req.MinSalary),
				MaxSalary: int64(req.MaxSalary),
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapJobToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "Job", pbEntity, nil)
		}
	}

	return &pb.JobReply{
		FederatedData: federatedData,
	}, nil
}

func (s *JobService) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.JobReply, error) {
	federatedData := make(map[string]*pb.Job)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.Job
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapJobToPb(&entity)
		}
	}

	return &pb.JobReply{
		FederatedData: federatedData,
	}, nil
}

func (s *JobService) UpdateJob(ctx context.Context, req *pb.UpdateJobRequest) (*pb.JobReply, error) {
	federatedData := make(map[string]*pb.Job)

	var entity models.Job
	entity.JobTitle = req.JobTitle
		entity.MinSalary = int64(req.MinSalary)
		entity.MaxSalary = int64(req.MaxSalary)
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.Job{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapJobToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "Job", pbEntity, nil)
		}
	}

	return &pb.JobReply{
		FederatedData: federatedData,
	}, nil
}

func (s *JobService) DeleteJob(ctx context.Context, req *pb.DeleteJobRequest) (*pb.DeleteJobReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.Job{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Job", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteJobReply{Message: "Delete completed"}, nil
}

func (s *JobService) ListJob(ctx context.Context, req *pb.ListJobRequest) (*pb.ListJobReply, error) {
	federatedResults := make(map[string]*pb.JobList)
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
		var results []models.Job
		query := db.WithContext(ctx).Model(&models.Job{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.Job, len(results))
			for i, r := range results {
				items[i] = mapJobToPb(&r)
			}
			federatedResults["tenant"] = &pb.JobList{Items: items}
		}
	}
	
	return &pb.ListJobReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapJobToPb(m *models.Job) *pb.Job {
	return &pb.Job{
		Id: uint64(m.ID),
		JobTitle: m.JobTitle,
				MinSalary: int64(m.MinSalary),
				MaxSalary: int64(m.MaxSalary),
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
