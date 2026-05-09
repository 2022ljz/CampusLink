package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"campuslink/internal/pkg/event"

	"github.com/segmentio/kafka-go"
)

type KafkaConsumer struct {
	db       *sql.DB
	brokers  []string
	groupID  string
	handlers []EventHandler
	writer   *kafka.Writer
}

func NewKafkaConsumer(db *sql.DB, brokers []string, groupID string, handlers ...EventHandler) *KafkaConsumer {
	return &KafkaConsumer{
		db:       db,
		brokers:  brokers,
		groupID:  groupID,
		handlers: handlers,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			RequiredAcks: kafka.RequireOne,
			Balancer:     &kafka.Hash{},
		},
	}
}

func PingKafka(ctx context.Context, brokers []string) error {
	if len(brokers) == 0 {
		return errors.New("missing kafka brokers")
	}
	conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		return err
	}
	return conn.Close()
}

func (c *KafkaConsumer) Close() error {
	return c.writer.Close()
}

func (c *KafkaConsumer) Run(ctx context.Context, topics ...string) {
	for _, topic := range topics {
		go c.runTopic(ctx, topic)
	}
}

func (c *KafkaConsumer) runTopic(ctx context.Context, topic string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		GroupID: c.groupID,
		Topic:   topic,
	})
	defer reader.Close()
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			time.Sleep(time.Second)
			continue
		}
		if err := c.handleMessage(ctx, topic, msg); err != nil {
			logKafkaEvent("kafka_consume", topic, "", "dead", err.Error(), "")
			_ = c.recordDeadLetter(ctx, topic, msg, err)
		}
		_ = reader.CommitMessages(ctx, msg)
	}
}

func (c *KafkaConsumer) handleMessage(ctx context.Context, topic string, msg kafka.Message) error {
	var e event.Envelope
	if err := json.Unmarshal(msg.Value, &e); err != nil {
		logKafkaEvent("kafka_consume", topic, "", "invalid", err.Error(), "")
		return err
	}
	claimed, err := c.claim(ctx, topic, e.EventID)
	if err != nil || !claimed {
		status := "duplicate"
		lastErr := ""
		if err != nil {
			status = "claim_failed"
			lastErr = err.Error()
		}
		logKafkaEvent("kafka_consume", topic, e.EventID, status, lastErr, e.TraceID)
		return err
	}
	for _, handler := range c.handlers {
		if err := handler.HandleEvent(ctx, topic, e); err != nil {
			logKafkaEvent("kafka_consume", topic, e.EventID, "handler_failed", err.Error(), e.TraceID)
			return err
		}
	}
	_, err = c.db.ExecContext(ctx, `UPDATE consumed_events SET status = 'done', updated_at = ? WHERE event_id = ? AND consumer_group = ?`,
		time.Now(), e.EventID, c.groupID)
	logKafkaEvent("kafka_consume", topic, e.EventID, "done", errorText(err), e.TraceID)
	return err
}

func (c *KafkaConsumer) claim(ctx context.Context, topic, eventID string) (bool, error) {
	if eventID == "" {
		eventID = topic + "-" + time.Now().Format(time.RFC3339Nano)
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO consumed_events
		(event_id, topic, consumer_group, status, created_at, updated_at)
		VALUES (?, ?, ?, 'processing', ?, ?)`,
		eventID, topic, c.groupID, time.Now(), time.Now())
	if err != nil {
		if isDuplicate(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (c *KafkaConsumer) recordDeadLetter(ctx context.Context, topic string, msg kafka.Message, cause error) error {
	errMsg := cause.Error()
	if len(errMsg) > 512 {
		errMsg = errMsg[:512]
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO dead_letter_events
		(topic, consumer_group, message_key, payload, error, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		topic, c.groupID, string(msg.Key), string(msg.Value), errMsg, time.Now())
	if err != nil {
		return err
	}
	return c.writer.WriteMessages(ctx, kafka.Message{
		Topic: topic + ".dlq",
		Key:   msg.Key,
		Value: msg.Value,
		Time:  time.Now(),
	})
}

func logKafkaEvent(operation, topic, eventID, status, lastError, traceID string) {
	row, _ := json.Marshal(map[string]any{
		"operation":     operation,
		"event_id":      eventID,
		"event_type":    "",
		"topic":         topic,
		"status":        status,
		"attempt_count": 0,
		"last_error":    lastError,
		"trace_id":      traceID,
	})
	fmt.Println(string(row))
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
