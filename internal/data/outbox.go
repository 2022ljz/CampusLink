package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"campuslink/internal/biz"
	"campuslink/internal/pkg/event"
	"campuslink/internal/pkg/trace"

	"github.com/segmentio/kafka-go"
)

type EventHandler interface {
	HandleEvent(context.Context, string, event.Envelope) error
}

type OutboxPublisher struct {
	db          *sql.DB
	brokers     []string
	kafka       bool
	handlers    []EventHandler
	maxAttempts int
	workerID    string
	lockTTL     time.Duration
}

func NewOutboxPublisher(db *sql.DB, brokers []string, kafkaEnabled bool) *OutboxPublisher {
	host, _ := os.Hostname()
	if host == "" {
		host = "unknown"
	}
	return &OutboxPublisher{db: db, brokers: brokers, kafka: kafkaEnabled, maxAttempts: 5, workerID: fmt.Sprintf("%s-%d", host, os.Getpid()), lockTTL: 30 * time.Second}
}

func (p *OutboxPublisher) RegisterHandler(handler EventHandler) {
	if handler != nil {
		p.handlers = append(p.handlers, handler)
	}
}

func (p *OutboxPublisher) Publish(ctx context.Context, topic string, e event.Envelope) error {
	e = trace.Attach(ctx, e)
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return err
	}
	now := time.Now()
	_, err = p.db.ExecContext(ctx, `INSERT INTO outbox_events
		(event_id, topic, event_type, biz_id, user_id, payload, trace_id, status, attempt_count, next_retry_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?)
		ON DUPLICATE KEY UPDATE updated_at = VALUES(updated_at)`,
		e.EventID, topic, e.EventType, e.BizID, e.UserID, string(payload), e.TraceID, now, now, now)
	logEvent("outbox_publish", topic, e, "pending", 0, "", e.TraceID)
	return err
}

func (p *OutboxPublisher) FlushPending(ctx context.Context, limit int) error {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := p.db.QueryContext(ctx, `SELECT id, event_id, topic, event_type, biz_id, user_id, payload,
		COALESCE(trace_id, ''), created_at FROM outbox_events
		WHERE status IN ('pending', 'retry', 'processing')
		  AND attempt_count < ?
		  AND next_retry_at <= ?
		  AND (status != 'processing' OR locked_until <= ?)
		ORDER BY id ASC LIMIT ?`, p.maxAttempts, time.Now(), time.Now(), limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var e event.Envelope
		var topic string
		var payload string
		var id int64
		if err := rows.Scan(&id, &e.EventID, &topic, &e.EventType, &e.BizID, &e.UserID, &payload, &e.TraceID, &e.OccurredAt); err != nil {
			return err
		}
		_ = json.Unmarshal([]byte(payload), &e.Payload)
		claimed, err := p.claim(ctx, id)
		if err != nil {
			return err
		}
		if !claimed {
			logEvent("outbox_claim", topic, e, "skipped", 0, "", e.TraceID)
			continue
		}
		if err := p.dispatch(ctx, topic, e); err != nil {
			logEvent("outbox_dispatch", topic, e, "retry", 0, err.Error(), e.TraceID)
			_ = p.markFailed(ctx, e, topic, err)
			continue
		}
		_, _ = p.db.ExecContext(ctx, `UPDATE outbox_events
			SET status = 'sent', locked_by = '', locked_until = NULL, last_error = '', updated_at = ?
			WHERE event_id = ? AND locked_by = ?`, time.Now(), e.EventID, p.workerID)
		logEvent("outbox_dispatch", topic, e, "sent", 0, "", e.TraceID)
	}
	return rows.Err()
}

func (p *OutboxPublisher) claim(ctx context.Context, id int64) (bool, error) {
	now := time.Now()
	res, err := p.db.ExecContext(ctx, `UPDATE outbox_events
		SET status = 'processing', locked_by = ?, locked_until = ?, updated_at = ?
		WHERE id = ?
		  AND status IN ('pending', 'retry', 'processing')
		  AND next_retry_at <= ?
		  AND (status != 'processing' OR locked_until <= ?)`,
		p.workerID, now.Add(p.lockTTL), now, id, now, now)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	return affected == 1, err
}

func (p *OutboxPublisher) Run(ctx context.Context, interval time.Duration, limit int) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		_ = p.FlushPending(ctx, limit)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *OutboxPublisher) dispatch(ctx context.Context, topic string, e event.Envelope) error {
	var errs []string
	for _, handler := range p.handlers {
		if err := handler.HandleEvent(ctx, topic, e); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if p.kafka {
		if err := p.writeKafka(ctx, topic, e); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func (p *OutboxPublisher) markFailed(ctx context.Context, e event.Envelope, topic string, err error) error {
	msg := err.Error()
	if len(msg) > 512 {
		msg = msg[:512]
	}
	attempts, execErr := p.currentAttempts(ctx, e.EventID)
	if execErr != nil {
		return execErr
	}
	nextAttempts := attempts + 1
	nextStatus := "retry"
	if nextAttempts >= p.maxAttempts {
		nextStatus = "dead"
	}
	nextRetry := time.Now().Add(retryBackoff(nextAttempts))
	_, execErr = p.db.ExecContext(ctx, `UPDATE outbox_events
		SET attempt_count = attempt_count + 1,
		    status = ?,
		    next_retry_at = ?,
		    locked_by = '',
		    locked_until = NULL,
		    last_error = ?,
		    updated_at = ?
		WHERE event_id = ? AND locked_by = ?`, nextStatus, nextRetry, msg, time.Now(), e.EventID, p.workerID)
	if execErr != nil {
		return execErr
	}
	if nextStatus == "dead" {
		return p.recordDeadLetter(ctx, topic, e, msg)
	}
	return nil
}

func (p *OutboxPublisher) currentAttempts(ctx context.Context, eventID string) (int, error) {
	var attempts int
	err := p.db.QueryRowContext(ctx, `SELECT attempt_count FROM outbox_events WHERE event_id = ?`, eventID).Scan(&attempts)
	return attempts, err
}

func retryBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		return time.Second
	}
	seconds := 1 << minInt(attempt-1, 6)
	return time.Duration(seconds) * time.Second
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (p *OutboxPublisher) recordDeadLetter(ctx context.Context, topic string, e event.Envelope, cause string) error {
	value, _ := json.Marshal(e)
	if len(cause) > 512 {
		cause = cause[:512]
	}
	_, err := p.db.ExecContext(ctx, `INSERT INTO dead_letter_events
		(topic, consumer_group, message_key, payload, error, created_at)
		VALUES (?, 'outbox-worker', ?, ?, ?, ?)`,
		topic, e.EventID, string(value), cause, time.Now())
	if err != nil {
		return err
	}
	if !p.kafka {
		return nil
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(p.brokers...),
		Topic:        topic + ".dlq",
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}
	defer writer.Close()
	return writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(e.EventID),
		Value: value,
		Time:  time.Now(),
	})
}

func (p *OutboxPublisher) writeKafka(ctx context.Context, topic string, e event.Envelope) error {
	value, err := json.Marshal(e)
	if err != nil {
		return err
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(p.brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}
	defer writer.Close()
	return writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(e.EventType),
		Value: value,
		Time:  e.OccurredAt,
	})
}

func logEvent(operation, topic string, e event.Envelope, status string, attemptCount int, lastError, traceID string) {
	row, _ := json.Marshal(map[string]any{
		"operation":     operation,
		"event_id":      e.EventID,
		"event_type":    e.EventType,
		"topic":         topic,
		"status":        status,
		"attempt_count": attemptCount,
		"last_error":    lastError,
		"trace_id":      traceID,
	})
	fmt.Println(string(row))
}

var _ biz.EventPublisher = (*OutboxPublisher)(nil)
