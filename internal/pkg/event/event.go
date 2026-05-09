package event

import (
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"time"
)

type Envelope struct {
	EventID    string
	EventType  string
	BizID      int64
	UserID     int64
	Payload    map[string]any
	OccurredAt time.Time
	TraceID    string
}

func New(eventType string, bizID, userID int64, payload map[string]any) Envelope {
	return Envelope{
		EventID:    NewID(),
		EventType:  eventType,
		BizID:      bizID,
		UserID:     userID,
		Payload:    payload,
		OccurredAt: time.Now(),
	}
}

func NewID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(buf[:])
}
