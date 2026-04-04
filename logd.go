package logd

import (
	"net/http"
	"time"

	"github.com/google/uuid"
)

type SourceType string

const (
	SourceHTTP SourceType = "http"
	SourceFile SourceType = "file"
	SourceTCP  SourceType = "tcp"
	SourceUDP  SourceType = "udp"
)

type RawLog struct {
	Data       http.Header
	Source     SourceType
	ReceivedAt time.Time
	RemoteAddr string
}

type Level string

const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
	LevelFatal Level = "fatal"
)

type LogEntry struct {
	ID         uuid.UUID
	Timestamp  time.Time
	Level      Level
	Fields     map[string]any
	Service    string
	Server     string
	Env        string
	ReceivedAt time.Time
	Source     SourceType
	Data       http.Header
}
