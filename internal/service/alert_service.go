package service

import (
	"encoding/json"
	"sync"
	"time"

	"telemetry-event-router/internal/domain"
)

// AlertItem is a single alert shown in the alert center.
type AlertItem struct {
	ID        string    `json:"id"`
	EventID   string    `json:"event_id"`
	DeviceID  string    `json:"device_id"`
	Metric    string    `json:"metric"`
	Value     float64   `json:"value"`
	Unit      string    `json:"unit"`
	Target    string    `json:"target"`
	CreatedAt time.Time `json:"created_at"`
}

// AlertService backs the alert center: it records accepted (non-suppressed)
// alerts and exposes them for the console and downstream consumers.
type AlertService struct {
	mu     sync.Mutex
	alerts []AlertItem
}

// NewAlertService builds an empty alert center.
func NewAlertService() *AlertService { return &AlertService{} }

// Record stores an accepted alert derived from the alert action payload.
func (s *AlertService) Record(target string, payload []byte) {
	var ev domain.Event
	if err := json.Unmarshal(payload, &ev); err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	item := AlertItem{
		ID:        time.Now().UTC().Format("20060102T150405.000000000") + "-" + ev.EventID,
		EventID:   ev.EventID,
		DeviceID:  ev.DeviceID,
		Metric:    ev.Metric,
		Value:     ev.Value,
		Unit:      ev.Unit,
		Target:    target,
		CreatedAt: time.Now().UTC(),
	}
	s.alerts = append(s.alerts, item)
}

// List returns recorded alerts, most recent first, up to limit items.
func (s *AlertService) List(limit int) []AlertItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > len(s.alerts) {
		limit = len(s.alerts)
	}
	out := make([]AlertItem, limit)
	for i := 0; i < limit; i++ {
		out[i] = s.alerts[len(s.alerts)-1-i]
	}
	return out
}
