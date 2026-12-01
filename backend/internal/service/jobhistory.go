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

type JobHistoryService struct {
	pb.UnimplementedJobHistoryServiceServer
	repo *repository.Repository
}

var _ = strconv.Itoa(0) // Prevent unused import error
var _ = strings.Contains("", "")
var _ = regexp.MustCompile("")
var _ = fmt.Sprint("")
var _ = time.Time{}

func NewJobHistoryService(repo *repository.Repository) *JobHistoryService {
	return &JobHistoryService{repo: repo}
}

func (s *JobHistoryService) CreateJobHistory(ctx context.Context, req *pb.CreateJobHistoryRequest) (*pb.JobHistoryReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if !ok { return nil, fmt.Errorf("database not found in context") }
	federatedData := make(map[string]*pb.JobHistory)

	entity := &models.JobHistory{
		StartDate: parseInstant(req.StartDate),
		EndDate: parseInstant(req.EndDate),
		Language: models.Language(req.Language),
			}
	
	if err := db.WithContext(ctx).Create(entity).Error; err == nil {
		federatedData["tenant"] = mapJobHistoryToPb(entity)
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "CREATE", "JobHistory", pbEntity, nil)
		}
	}

	return &pb.JobHistoryReply{
		FederatedData: federatedData,
	}, nil
}

func (s *JobHistoryService) GetJobHistory(ctx context.Context, req *pb.GetJobHistoryRequest) (*pb.JobHistoryReply, error) {
	federatedData := make(map[string]*pb.JobHistory)

	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		var entity models.JobHistory
		if err := db.WithContext(ctx).First(&entity, req.Id).Error; err == nil {
			federatedData["tenant"] = mapJobHistoryToPb(&entity)
		}
	}

	return &pb.JobHistoryReply{
		FederatedData: federatedData,
	}, nil
}

func (s *JobHistoryService) UpdateJobHistory(ctx context.Context, req *pb.UpdateJobHistoryRequest) (*pb.JobHistoryReply, error) {
	federatedData := make(map[string]*pb.JobHistory)

	var entity models.JobHistory
	entity.StartDate = parseInstant(req.StartDate)
	entity.EndDate = parseInstant(req.EndDate)
	entity.Language = models.Language(req.Language)
	
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		if err := db.WithContext(ctx).Model(&models.JobHistory{}).Where("id = ?", req.Id).Save(&entity).Error; err == nil {
			federatedData["tenant"] = mapJobHistoryToPb(&entity)
		}
	}

	for role, pbEntity := range federatedData {
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, role, "UPDATE", "JobHistory", pbEntity, nil)
		}
	}

	return &pb.JobHistoryReply{
		FederatedData: federatedData,
	}, nil
}

func (s *JobHistoryService) DeleteJobHistory(ctx context.Context, req *pb.DeleteJobHistoryRequest) (*pb.DeleteJobHistoryReply, error) {
	db, ok := ctx.Value("tenantDBConn").(*gorm.DB)
	if ok {
		db.WithContext(ctx).Where("id = ?", req.Id).Delete(&models.JobHistory{})
		if config.AppConfig != nil {
			messaging.PublishEvent(config.AppConfig.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "JobHistory", map[string]interface{}{"id": req.Id}, nil)
		}
	}
	return &pb.DeleteJobHistoryReply{Message: "Delete completed"}, nil
}

func (s *JobHistoryService) ListJobHistory(ctx context.Context, req *pb.ListJobHistoryRequest) (*pb.ListJobHistoryReply, error) {
	federatedResults := make(map[string]*pb.JobHistoryList)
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
		var results []models.JobHistory
		query := db.WithContext(ctx).Model(&models.JobHistory{})
		query = applyFilters(query)
		if req.Sort != "" {
			query = query.Order(strings.ReplaceAll(req.Sort, ",", " "))
		}
		var count int64
		query.Count(&count)
		total = count

		if err := query.Limit(int(pageSize)).Offset(int(offset)).Find(&results).Error; err == nil {
			items := make([]*pb.JobHistory, len(results))
			for i, r := range results {
				items[i] = mapJobHistoryToPb(&r)
			}
			federatedResults["tenant"] = &pb.JobHistoryList{Items: items}
		}
	}
	
	return &pb.ListJobHistoryReply{
		FederatedResults: federatedResults,
		Total:            total,
	}, nil
}

func mapJobHistoryToPb(m *models.JobHistory) *pb.JobHistory {
	return &pb.JobHistory{
		Id: uint64(m.ID),
		StartDate: m.StartDate.Format(time.RFC3339),
		EndDate: m.EndDate.Format(time.RFC3339),
		Language: string(m.Language),
				CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}
