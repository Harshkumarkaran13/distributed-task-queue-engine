package store

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaFS embed.FS

var (
	ErrNotFound = errors.New("job not found")
	ErrRunning  = errors.New("a running job cannot be cancelled")
)

type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	AvailableAt time.Time       `json:"available_at"`
	Result      json.RawMessage `json:"result,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
}

type PendingEvent struct {
	ID    int64
	JobID string
}

type Store struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) Migrate(ctx context.Context) error {
	schema, err := schemaFS.ReadFile("schema.sql")
	if err != nil {
		return fmt.Errorf("read schema: %w", err)
	}
	for _, statement := range strings.Split(string(schema), ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err := s.pool.Exec(ctx, statement); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
	}
	return nil
}

func (s *Store) Create(ctx context.Context, queue string, payload json.RawMessage, maxAttempts int, availableAt time.Time) (Job, error) {
	id, err := newUUID()
	if err != nil {
		return Job{}, err
	}
	if availableAt.IsZero() {
		availableAt = time.Now().UTC()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Job{}, err
	}
	defer tx.Rollback(ctx)
	job, err := scanJob(tx.QueryRow(ctx, `
		INSERT INTO jobs (id, queue, payload, max_attempts, available_at)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING `+jobColumns, id, queue, []byte(payload), maxAttempts, availableAt))
	if err != nil {
		return Job{}, fmt.Errorf("insert job: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO outbox (job_id, available_at) VALUES ($1, $2)`, id, availableAt); err != nil {
		return Job{}, fmt.Errorf("insert outbox event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Job{}, fmt.Errorf("commit job: %w", err)
	}
	return job, nil
}

const jobColumns = `id::text, queue, payload, status, attempts, max_attempts, created_at, updated_at,
	available_at, result, COALESCE(last_error, ''), completed_at`

type rowScanner interface{ Scan(...any) error }

func scanJob(row rowScanner) (Job, error) {
	var job Job
	var payload, result []byte
	var completedAt *time.Time
	err := row.Scan(&job.ID, &job.Queue, &payload, &job.Status, &job.Attempts, &job.MaxAttempts,
		&job.CreatedAt, &job.UpdatedAt, &job.AvailableAt, &result, &job.LastError, &completedAt)
	if err != nil {
		return Job{}, err
	}
	job.Payload = json.RawMessage(payload)
	job.Result = json.RawMessage(result)
	job.CompletedAt = completedAt
	return job, nil
}

func (s *Store) Get(ctx context.Context, id string) (Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return job, err
}

func (s *Store) List(ctx context.Context, queue, status string, limit int) ([]Job, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs
		WHERE ($1 = '' OR queue = $1) AND ($2 = '' OR status = $2)
		ORDER BY created_at DESC LIMIT $3`, queue, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]Job, 0)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (s *Store) Cancel(ctx context.Context, id string) (Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx, `UPDATE jobs
		SET status = 'cancelled', updated_at = NOW(), completed_at = NOW(), last_error = 'cancelled',
			locked_by = NULL, locked_message_id = NULL, locked_until = NULL
		WHERE id = $1 AND status = 'queued' RETURNING `+jobColumns, id))
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Job{}, err
	}
	existing, getErr := s.Get(ctx, id)
	if getErr != nil {
		return Job{}, getErr
	}
	if existing.Status == "running" {
		return Job{}, ErrRunning
	}
	return existing, nil
}

// DispatchBatch publishes locked outbox rows before marking them delivered.
// A crash after XADD but before commit can produce a duplicate stream entry;
// workers use the PostgreSQL job lease and terminal status to suppress it.
func (s *Store) DispatchBatch(ctx context.Context, limit int, publish func(context.Context, string) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT id, job_id::text FROM outbox
		WHERE published_at IS NULL AND available_at <= NOW()
		ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	var events []PendingEvent
	for rows.Next() {
		var event PendingEvent
		if err := rows.Scan(&event.ID, &event.JobID); err != nil {
			rows.Close()
			return 0, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	for _, event := range events {
		if err := publish(ctx, event.JobID); err != nil {
			return 0, err
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = NOW() WHERE id = $1`, event.ID); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(events), nil
}

type StartResult struct {
	Job         Job
	Process     bool
	Acknowledge bool
}

func (s *Store) BeginAttempt(ctx context.Context, id, workerID, messageID string, lease time.Duration) (StartResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return StartResult{}, err
	}
	defer tx.Rollback(ctx)
	var job Job
	var payload, result []byte
	var completedAt *time.Time
	var lockedUntil *time.Time
	var lockedMessageID *string
	err = tx.QueryRow(ctx, `SELECT `+jobColumns+`, locked_until, locked_message_id FROM jobs WHERE id = $1 FOR UPDATE`, id).
		Scan(&job.ID, &job.Queue, &payload, &job.Status, &job.Attempts, &job.MaxAttempts, &job.CreatedAt,
			&job.UpdatedAt, &job.AvailableAt, &result, &job.LastError, &completedAt, &lockedUntil, &lockedMessageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return StartResult{Acknowledge: true}, nil
	}
	if err != nil {
		return StartResult{}, err
	}
	job.Payload = json.RawMessage(payload)
	job.Result = json.RawMessage(result)
	job.CompletedAt = completedAt
	if job.Status == "succeeded" || job.Status == "failed" || job.Status == "cancelled" {
		return StartResult{Job: job, Acknowledge: true}, nil
	}
	if job.Status == "running" && lockedUntil != nil && lockedUntil.After(time.Now()) {
		duplicateMessage := lockedMessageID == nil || *lockedMessageID != messageID
		return StartResult{Job: job, Acknowledge: duplicateMessage}, nil
	}
	if job.AvailableAt.After(time.Now()) {
		return StartResult{Job: job, Acknowledge: true}, nil
	}
	if job.Attempts >= job.MaxAttempts {
		_, err := tx.Exec(ctx, `UPDATE jobs SET status = 'failed', updated_at = NOW(), completed_at = NOW(),
			last_error = COALESCE(last_error, 'attempt limit reached'), locked_by = NULL,
			locked_message_id = NULL, locked_until = NULL WHERE id = $1`, id)
		if err != nil {
			return StartResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return StartResult{}, err
		}
		job.Status = "failed"
		return StartResult{Job: job, Acknowledge: true}, nil
	}
	job, err = scanJob(tx.QueryRow(ctx, `UPDATE jobs SET status = 'running', attempts = attempts + 1,
		updated_at = NOW(), locked_by = $2, locked_message_id = $3,
		locked_until = NOW() + ($4::double precision * INTERVAL '1 microsecond')
		WHERE id = $1 RETURNING `+jobColumns, id, workerID, messageID, lease.Microseconds()))
	if err != nil {
		return StartResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return StartResult{}, err
	}
	return StartResult{Job: job, Process: true}, nil
}

func (s *Store) Succeed(ctx context.Context, id, workerID string, result json.RawMessage) error {
	command, err := s.pool.Exec(ctx, `UPDATE jobs SET status = 'succeeded', result = $3, updated_at = NOW(),
		completed_at = NOW(), locked_by = NULL, locked_message_id = NULL, locked_until = NULL, last_error = NULL
		WHERE id = $1 AND locked_by = $2 AND status = 'running'`, id, workerID, nullableJSON(result))
	if err != nil {
		return err
	}
	if command.RowsAffected() != 1 {
		return errors.New("job lease was lost before completion")
	}
	return nil
}

func (s *Store) Fail(ctx context.Context, id, workerID string, cause error, retryInitial, retryMaximum time.Duration) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var attempts, maxAttempts int
	var status string
	err = tx.QueryRow(ctx, `SELECT attempts, max_attempts, status FROM jobs WHERE id = $1 AND locked_by = $2 FOR UPDATE`, id, workerID).
		Scan(&attempts, &maxAttempts, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, errors.New("job lease was lost before failure was recorded")
	}
	if err != nil {
		return false, err
	}
	if status != "running" {
		return false, errors.New("job is no longer running")
	}
	message := cause.Error()
	if len(message) > 2000 {
		message = message[:2000]
	}
	retry := attempts < maxAttempts
	if retry {
		delay := retryDelay(attempts, retryInitial, retryMaximum)
		_, err = tx.Exec(ctx, `UPDATE jobs SET status = 'queued', updated_at = NOW(), last_error = $3,
			available_at = NOW() + ($4::double precision * INTERVAL '1 microsecond'), locked_by = NULL,
			locked_message_id = NULL, locked_until = NULL WHERE id = $1 AND locked_by = $2`,
			id, workerID, message, delay.Microseconds())
		if err == nil {
			_, err = tx.Exec(ctx, `INSERT INTO outbox (job_id, available_at) VALUES ($1, NOW() + ($2::double precision * INTERVAL '1 microsecond'))`, id, delay.Microseconds())
		}
	} else {
		_, err = tx.Exec(ctx, `UPDATE jobs SET status = 'failed', updated_at = NOW(), completed_at = NOW(),
			last_error = $3, locked_by = NULL, locked_message_id = NULL, locked_until = NULL WHERE id = $1 AND locked_by = $2`, id, workerID, message)
	}
	if err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return retry, nil
}

func retryDelay(attempt int, initial, maximum time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	factor := math.Pow(2, float64(attempt-1))
	delay := time.Duration(float64(initial) * factor)
	if delay < initial || delay > maximum {
		return maximum
	}
	return delay
}

func nullableJSON(raw json.RawMessage) any {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return nil
	}
	return []byte(raw)
}

func newUUID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	encoded := hex.EncodeToString(value[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s", encoded[:8], encoded[8:12], encoded[12:16], encoded[16:20], encoded[20:]), nil
}
