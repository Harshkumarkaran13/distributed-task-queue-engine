package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/harshk/taskqueue/internal/metrics"
	"github.com/harshk/taskqueue/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)

type TaskQueueServer interface {
	SubmitJob(context.Context, *structpb.Struct) (*structpb.Struct, error)
	GetJob(context.Context, *structpb.Struct) (*structpb.Struct, error)
	ListJobs(context.Context, *structpb.Struct) (*structpb.Struct, error)
	CancelJob(context.Context, *structpb.Struct) (*structpb.Struct, error)
}

type Service struct {
	Store   *store.Store
	Metrics *metrics.Metrics
}

func (s *Service) SubmitJob(ctx context.Context, request *structpb.Struct) (*structpb.Struct, error) {
	fields := request.GetFields()
	if value, exists := fields["queue"]; exists {
		if _, ok := value.GetKind().(*structpb.Value_StringValue); !ok {
			return nil, status.Error(codes.InvalidArgument, "queue must be a string")
		}
	}
	queue := stringField(fields, "queue", "default")
	if queue == "" || len(queue) > 128 {
		return nil, status.Error(codes.InvalidArgument, "queue must contain 1-128 characters")
	}
	payloadValue, ok := fields["payload"]
	_, payloadIsNull := payloadValue.GetKind().(*structpb.Value_NullValue)
	if !ok || payloadValue == nil || payloadIsNull {
		return nil, status.Error(codes.InvalidArgument, "payload is required and cannot be null")
	}
	if payloadValue.GetStructValue() == nil {
		return nil, status.Error(codes.InvalidArgument, "payload must be a JSON object")
	}
	payload, err := json.Marshal(payloadValue.AsInterface())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "encode payload: %v", err)
	}
	if len(payload) > 1<<20 {
		return nil, status.Error(codes.InvalidArgument, "payload exceeds the 1 MiB limit")
	}
	maxAttempts := 5
	if value, exists := fields["max_attempts"]; exists {
		if value.GetNumberValue() < 1 || value.GetNumberValue() > 20 || value.GetNumberValue() != float64(int(value.GetNumberValue())) {
			return nil, status.Error(codes.InvalidArgument, "max_attempts must be an integer from 1 to 20")
		}
		maxAttempts = int(value.GetNumberValue())
	}
	availableAt := time.Now().UTC()
	if value, exists := fields["scheduled_at"]; exists {
		if value.GetStringValue() == "" {
			return nil, status.Error(codes.InvalidArgument, "scheduled_at must be RFC3339")
		}
		availableAt, err = time.Parse(time.RFC3339, value.GetStringValue())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "scheduled_at must be RFC3339")
		}
		if availableAt.Before(time.Now().Add(-time.Minute)) {
			return nil, status.Error(codes.InvalidArgument, "scheduled_at cannot be more than one minute in the past")
		}
	}
	job, err := s.Store.Create(ctx, queue, payload, maxAttempts, availableAt)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create job: %v", err)
	}
	s.Metrics.Submitted.Inc()
	return jobResponse(job)
}

func (s *Service) GetJob(ctx context.Context, request *structpb.Struct) (*structpb.Struct, error) {
	id, err := requiredID(request.GetFields())
	if err != nil {
		return nil, err
	}
	job, err := s.Store.Get(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get job: %v", err)
	}
	return jobResponse(job)
}

func (s *Service) ListJobs(ctx context.Context, request *structpb.Struct) (*structpb.Struct, error) {
	fields := request.GetFields()
	if value, exists := fields["queue"]; exists {
		if _, ok := value.GetKind().(*structpb.Value_StringValue); !ok {
			return nil, status.Error(codes.InvalidArgument, "queue must be a string")
		}
	}
	if value, exists := fields["status"]; exists {
		if _, ok := value.GetKind().(*structpb.Value_StringValue); !ok {
			return nil, status.Error(codes.InvalidArgument, "status must be a string")
		}
	}
	queue := stringField(fields, "queue", "")
	statusFilter := stringField(fields, "status", "")
	if statusFilter != "" && !validJobStatus(statusFilter) {
		return nil, status.Error(codes.InvalidArgument, "status must be queued, running, succeeded, failed, or cancelled")
	}
	limit := 25
	if value, exists := fields["limit"]; exists {
		if value.GetNumberValue() < 1 || value.GetNumberValue() > 100 || value.GetNumberValue() != float64(int(value.GetNumberValue())) {
			return nil, status.Error(codes.InvalidArgument, "limit must be an integer from 1 to 100")
		}
		limit = int(value.GetNumberValue())
	}
	jobs, err := s.Store.List(ctx, queue, statusFilter, limit)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list jobs: %v", err)
	}
	values := make([]*structpb.Value, 0, len(jobs))
	for _, job := range jobs {
		value, err := jobValue(job)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "encode job: %v", err)
		}
		values = append(values, value)
	}
	response, err := structpb.NewStruct(map[string]any{})
	if err != nil {
		return nil, err
	}
	response.Fields["jobs"] = structpb.NewListValue(&structpb.ListValue{Values: values})
	return response, nil
}

func (s *Service) CancelJob(ctx context.Context, request *structpb.Struct) (*structpb.Struct, error) {
	id, err := requiredID(request.GetFields())
	if err != nil {
		return nil, err
	}
	job, err := s.Store.Cancel(ctx, id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return nil, status.Error(codes.NotFound, "job not found")
	case errors.Is(err, store.ErrRunning):
		return nil, status.Error(codes.FailedPrecondition, "running jobs cannot be cancelled")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "cancel job: %v", err)
	}
	return jobResponse(job)
}

func requiredID(fields map[string]*structpb.Value) (string, error) {
	id := stringField(fields, "id", "")
	if !uuidPattern.MatchString(id) {
		return "", status.Error(codes.InvalidArgument, "id must be a UUID")
	}
	return id, nil
}

func stringField(fields map[string]*structpb.Value, name, fallback string) string {
	if value, exists := fields[name]; exists && value.GetKind() != nil {
		return value.GetStringValue()
	}
	return fallback
}

func jobResponse(job store.Job) (*structpb.Struct, error) {
	value, err := jobValue(job)
	if err != nil {
		return nil, err
	}
	response, err := structpb.NewStruct(map[string]any{})
	if err != nil {
		return nil, err
	}
	response.Fields["job"] = value
	return response, nil
}

func jobValue(job store.Job) (*structpb.Value, error) {
	var payload any
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}
	value := map[string]any{
		"id": job.ID, "queue": job.Queue, "payload": payload, "status": job.Status,
		"attempts": float64(job.Attempts), "max_attempts": float64(job.MaxAttempts),
		"created_at":   job.CreatedAt.UTC().Format(time.RFC3339Nano),
		"updated_at":   job.UpdatedAt.UTC().Format(time.RFC3339Nano),
		"available_at": job.AvailableAt.UTC().Format(time.RFC3339Nano),
	}
	if len(job.Result) > 0 {
		var result any
		if err := json.Unmarshal(job.Result, &result); err != nil {
			return nil, fmt.Errorf("decode result: %w", err)
		}
		value["result"] = result
	}
	if job.LastError != "" {
		value["last_error"] = job.LastError
	}
	if job.CompletedAt != nil {
		value["completed_at"] = job.CompletedAt.UTC().Format(time.RFC3339Nano)
	}
	return structpb.NewValue(value)
}

func validJobStatus(value string) bool {
	switch value {
	case "queued", "running", "succeeded", "failed", "cancelled":
		return true
	default:
		return false
	}
}
