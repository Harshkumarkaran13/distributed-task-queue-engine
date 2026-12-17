package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/harshk/taskqueue/internal/config"
	"github.com/harshk/taskqueue/internal/metrics"
	"github.com/harshk/taskqueue/internal/store"
	"github.com/harshk/taskqueue/internal/stream"
)

type Worker struct {
	ID      string
	Store   *store.Store
	Stream  *stream.Redis
	Config  config.Config
	Handler *Registry
	Metrics *metrics.Metrics
	Logger  *slog.Logger
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		messages, err := w.Stream.Reclaim(ctx, w.ID, w.Config.ReclaimIdle, 25)
		if err != nil {
			w.Logger.Error("reclaim pending jobs", "error", err)
		} else {
			w.processMessages(ctx, messages)
		}
		messages, err = w.Stream.Read(ctx, w.ID, 10, w.Config.BlockDuration)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.Logger.Error("read Redis stream", "error", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(w.Config.PollInterval):
			}
			continue
		}
		w.processMessages(ctx, messages)
	}
}

func (w *Worker) processMessages(ctx context.Context, messages []stream.Message) {
	for _, message := range messages {
		if err := ctx.Err(); err != nil {
			return
		}
		if err := w.process(ctx, message); err != nil {
			w.Logger.Error("process job message", "message_id", message.ID, "job_id", message.JobID, "error", err)
		}
	}
}

func (w *Worker) process(ctx context.Context, message stream.Message) error {
	started := time.Now()
	claim, err := w.Store.BeginAttempt(ctx, message.JobID, w.ID, message.ID, w.Config.LeaseDuration)
	if err != nil {
		return err
	}
	if !claim.Process {
		if claim.Acknowledge {
			return w.Stream.Ack(ctx, message.ID)
		}
		return nil
	}

	handlerCtx, cancel := context.WithTimeout(ctx, w.Config.HandlerTimeout)
	defer cancel()
	result, handlerErr := w.Handler.Execute(handlerCtx, claim.Job)
	if handlerErr == nil {
		err = w.Store.Succeed(ctx, claim.Job.ID, w.ID, result)
		if err != nil {
			return err
		}
		w.Metrics.Attempts.WithLabelValues("succeeded").Inc()
		w.Metrics.Duration.WithLabelValues("succeeded").Observe(time.Since(started).Seconds())
		return w.Stream.Ack(ctx, message.ID)
	}

	retry, err := w.Store.Fail(ctx, claim.Job.ID, w.ID, handlerErr, w.Config.RetryInitial, w.Config.RetryMaximum)
	if err != nil {
		return err
	}
	outcome := "failed"
	if retry {
		outcome = "retry"
	}
	w.Metrics.Attempts.WithLabelValues(outcome).Inc()
	w.Metrics.Duration.WithLabelValues(outcome).Observe(time.Since(started).Seconds())
	w.Logger.Warn("job handler returned an error", "job_id", claim.Job.ID, "attempt", claim.Job.Attempts, "retry", retry, "error", handlerErr)
	return w.Stream.Ack(ctx, message.ID)
}

func EncodeResult(value any) (json.RawMessage, error) {
	encoded, err := json.Marshal(value)
	return json.RawMessage(encoded), err
}
