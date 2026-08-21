// Command server starts the telemetry event routing rule engine service.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/config"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/httpapi"
	"telemetry-event-router/internal/service"
	"telemetry-event-router/internal/store/sqlite"
	"telemetry-event-router/internal/worker"
)

const version = "0.2.0"

func main() {
	cfg := config.Load()

	if err := os.MkdirAll(filepath.Dir(cfg.DBPath), 0o755); err != nil {
		log.Fatalf("create data dir: %v", err)
	}

	store, err := sqlite.New(cfg.DBPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer store.Close()

	eventStore, ruleStore, traceStore, deadStore, archiveStore, alertStore, auditStore := store.Stores()

	// Action executors with safeguards.
	signer := action.NewSigner(cfg.SignSecret)
	breaker := action.NewCircuitBreaker(cfg.BreakerThreshold, cfg.BreakerCooldown)
	forwarder := action.NewForwarder(signer, breaker)
	archiver := action.NewArchiveWriter(archiveStore)

	alerter := action.NewAlerter(action.AlertPolicy{
		DeadBand:     cfg.AlertDeadBand,
		RepeatWindow: cfg.AlertRepeatWindow,
	})
	alertCenter := service.NewAlertService()
	// Persist accepted alerts into the alert store and the in-memory center.
	alerter.SetOnAcceptWithState(func(accepted action.AlertAcceptance) {
		alertCenter.Record(accepted.Target, accepted.Payload)
		if ev, ok := decodeAlertEvent(accepted.Payload); ok {
			rec := &domain.Alert{
				EventID:   ev.EventID,
				DeviceID:  ev.DeviceID,
				Metric:    ev.Metric,
				Value:     ev.Value,
				Unit:      ev.Unit,
				Target:    accepted.Target,
				StateKey:  accepted.StateKey,
				Payload:   accepted.Payload,
				CreatedAt: time.Now().UTC(),
			}
			_ = alertStore.Create(context.Background(), rec)
		}
	})

	reg := action.NewRegistry(forwarder, archiver, alerter)

	audit := service.NewAuditService(auditStore)

	async := worker.New(deadStore, reg)

	eventSvc := service.NewEventService(eventStore, ruleStore, traceStore, deadStore, reg, async, audit)
	ruleSvc := service.NewRuleService(ruleStore, audit)
	querySvc := service.NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore)
	deadSvc := service.NewDeadLetterService(deadStore, reg, audit)

	h := httpapi.NewHandler(eventSvc, ruleSvc, querySvc, deadSvc, alertCenter, version)

	mux := h.Router()
	if cfg.StaticDir != "" {
		mux = httpapi.WithStatic(mux, cfg.StaticDir)
	}

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Background async retry worker.
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()
	go async.Run(workerCtx)

	go func() {
		log.Printf("listening on %s", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	log.Println("shutting down")
	cancelWorker()
	async.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}
}

// decodeAlertEvent extracts the alertable telemetry fields from an alert payload.
func decodeAlertEvent(payload []byte) (domain.Event, bool) {
	var ev domain.Event
	if err := json.Unmarshal(payload, &ev); err != nil {
		return domain.Event{}, false
	}
	return ev, true
}
