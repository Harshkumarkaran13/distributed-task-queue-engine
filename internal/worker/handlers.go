package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/harshk/taskqueue/internal/store"
)

type Handler interface {
	Execute(context.Context, store.Job) (json.RawMessage, error)
}

type HandlerFunc func(context.Context, store.Job) (json.RawMessage, error)

func (f HandlerFunc) Execute(ctx context.Context, job store.Job) (json.RawMessage, error) {
	return f(ctx, job)
}

type Registry struct {
	handlers map[string]Handler
}

func NewRegistry() *Registry { return &Registry{handlers: make(map[string]Handler)} }

func (r *Registry) Register(name string, handler Handler) {
	r.handlers[name] = handler
}

func (r *Registry) Execute(ctx context.Context, job store.Job) (json.RawMessage, error) {
	var envelope struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(job.Payload, &envelope); err != nil {
		return nil, fmt.Errorf("decode task type: %w", err)
	}
	if envelope.Type == "" {
		envelope.Type = "echo"
	}
	handler, exists := r.handlers[envelope.Type]
	if !exists {
		return nil, fmt.Errorf("no handler registered for task type %q", envelope.Type)
	}
	return handler.Execute(ctx, job)
}

func Builtins(workerID string) *Registry {
	registry := NewRegistry()
	registry.Register("echo", HandlerFunc(func(_ context.Context, job store.Job) (json.RawMessage, error) {
		var input map[string]any
		if err := json.Unmarshal(job.Payload, &input); err != nil {
			return nil, err
		}
		result := map[string]any{"type": "echo", "processed_by": workerID}
		if value, ok := input["value"]; ok {
			result["value"] = value
		}
		encoded, err := json.Marshal(result)
		return encoded, err
	}))
	registry.Register("fail", HandlerFunc(func(_ context.Context, _ store.Job) (json.RawMessage, error) {
		return nil, errors.New("requested demo failure")
	}))
	return registry
}
