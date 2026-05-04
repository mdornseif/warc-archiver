package sources

import (
	"encoding/json"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// HTTPErrorEvent is one record written to the error log.
type HTTPErrorEvent struct {
	Time    time.Time `json:"time"`
	Source  string    `json:"source"`           // e.g. "commoncrawl", "memento", "live"
	URL     string    `json:"url"`
	Status  int       `json:"status,omitempty"` // HTTP status; 0 for network/timeout errors
	Attempt int       `json:"attempt"`          // 1-based attempt number
	MaxAttempts int   `json:"max_attempts"`
	Error   string    `json:"error"`
	Final   bool      `json:"final"`            // true = no more retries will be made
}

// ErrorLog appends HTTP error events as JSON lines to a file.
// All methods are safe for concurrent use. A nil *ErrorLog is a valid no-op sink.
type ErrorLog struct {
	mu    sync.Mutex
	enc   *json.Encoder
	f     *os.File
	path  string
	count int64
}

// NewErrorLog creates (or truncates) the file at path and returns an ErrorLog.
func NewErrorLog(path string) (*ErrorLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return nil, err
	}
	return &ErrorLog{enc: json.NewEncoder(f), f: f, path: path}, nil
}

// Record appends one event. Safe to call on a nil receiver (no-op).
func (l *ErrorLog) Record(e HTTPErrorEvent) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.enc.Encode(e); err != nil {
		log.Printf("[errorlog] write failed: %v", err)
		return
	}
	atomic.AddInt64(&l.count, 1)
}

// HasRecords reports whether at least one event was written.
func (l *ErrorLog) HasRecords() bool {
	if l == nil {
		return false
	}
	return atomic.LoadInt64(&l.count) > 0
}

// Path returns the file path of this error log.
func (l *ErrorLog) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Close flushes and closes the underlying file.
func (l *ErrorLog) Close() error {
	if l == nil {
		return nil
	}
	return l.f.Close()
}
