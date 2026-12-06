package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"simple-service/internal/analytics"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

type config struct {
	port        string
	redisAddr   string
	redisPass   string
	redisDB     int
	redisQueue  string
	cacheTTL    time.Duration
	channelSize int
}

type metrics struct {
	ingested  prometheus.Counter
	errors    *prometheus.CounterVec
	latency   *prometheus.HistogramVec
	anomalies prometheus.Counter
	rate      prometheus.Gauge
	current   prometheus.Gauge
	rolling   prometheus.Gauge
}

type app struct {
	cfg      config
	log      *slog.Logger
	redis    *redis.Client
	analyzer *analytics.Analyzer
	events   chan analytics.Metric
	metrics  metrics
	worker   bool
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func main() {
	workerMode := flag.Bool("worker", false, "run the shared analytics worker")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := loadConfig()
	if err != nil {
		log.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	a := &app{
		cfg:     cfg,
		log:     log,
		redis:   redis.NewClient(&redis.Options{Addr: cfg.redisAddr, Password: cfg.redisPass, DB: cfg.redisDB}),
		events:  make(chan analytics.Metric, cfg.channelSize),
		metrics: newMetrics(),
		worker:  *workerMode,
	}
	if a.worker {
		a.analyzer = analytics.New()
	}

	workerDone := make(chan struct{})
	consumerDone := make(chan struct{})
	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	defer stopConsumer()
	if a.worker {
		go a.consumeQueue(consumerCtx, consumerDone)
		go a.runAnalyzer(workerDone)
	} else {
		go a.runPublisher(workerDone)
	}

	server := &http.Server{
		Addr:              ":" + cfg.port,
		Handler:           a.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() {
		log.Info("server started", "port", cfg.port, "redis", cfg.redisAddr, "worker", a.worker)
		serverErrors <- server.ListenAndServe()
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-signals:
		log.Info("shutdown signal", "signal", sig)
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Error("server stopped", "error", err)
		}
	}

	stopConsumer()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Error("HTTP shutdown", "error", err)
	}
	if a.worker {
		select {
		case <-consumerDone:
		case <-ctx.Done():
		}
	} else {
		close(a.events)
	}
	select {
	case <-workerDone:
	case <-ctx.Done():
		log.Error("worker shutdown timed out")
	}
	if err := a.redis.Close(); err != nil {
		log.Error("Redis shutdown", "error", err)
	}
}

func loadConfig() (config, error) {
	cfg := config{
		port:        getEnv("PORT", "8080"),
		redisAddr:   getEnv("REDIS_ADDR", "localhost:6379"),
		redisPass:   os.Getenv("REDIS_PASSWORD"),
		redisQueue:  getEnv("REDIS_QUEUE", "iot:events"),
		cacheTTL:    10 * time.Minute,
		channelSize: 2048,
	}
	var err error
	if value := getEnv("CACHE_TTL", "10m"); value != "" {
		cfg.cacheTTL, err = time.ParseDuration(value)
		if err != nil || cfg.cacheTTL <= 0 {
			return cfg, fmt.Errorf("CACHE_TTL must be a positive duration")
		}
	}
	if value := os.Getenv("REDIS_DB"); value != "" {
		cfg.redisDB, err = strconv.Atoi(value)
		if err != nil || cfg.redisDB < 0 {
			return cfg, fmt.Errorf("REDIS_DB must be a non-negative integer")
		}
	}
	if value := os.Getenv("CHANNEL_SIZE"); value != "" {
		cfg.channelSize, err = strconv.Atoi(value)
		if err != nil || cfg.channelSize <= 0 {
			return cfg, fmt.Errorf("CHANNEL_SIZE must be a positive integer")
		}
	}
	return cfg, nil
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func newMetrics() metrics {
	m := metrics{
		ingested: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "iot_ingest_requests_total", Help: "Accepted metric events.",
		}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_errors_total", Help: "Processing errors by stage.",
		}, []string{"stage"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "iot_http_request_duration_seconds", Help: "HTTP request latency.",
			Buckets: prometheus.DefBuckets,
		}, []string{"endpoint"}),
		anomalies: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "iot_anomalies_total", Help: "Detected RPS anomalies.",
		}),
		rate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "iot_anomaly_rate", Help: "Share of analyzed events marked as anomalies.",
		}),
		current: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "iot_current_rps", Help: "RPS value from the latest event.",
		}),
		rolling: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "iot_rolling_rps", Help: "Rolling average RPS over 50 events.",
		}),
	}
	return m
}

func (a *app) routes() http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(a.metrics.ingested, a.metrics.errors, a.metrics.latency)
	if a.worker {
		registry.MustRegister(a.metrics.anomalies, a.metrics.rate, a.metrics.current, a.metrics.rolling)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /ingest", a.instrument("ingest", a.ingest))
	mux.Handle("GET /analyze", a.instrument("analyze", a.analyze))
	mux.Handle("GET /healthz", a.instrument("healthz", a.healthz))
	mux.Handle("GET /readyz", a.instrument("readyz", a.readyz))
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return mux
}

func (a *app) instrument(endpoint string, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		writer := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next(writer, r)
		a.metrics.latency.WithLabelValues(endpoint).Observe(time.Since(start).Seconds())
	})
}

func (a *app) ingest(w http.ResponseWriter, r *http.Request) {
	var metric analytics.Metric
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&metric); err != nil {
		a.fail(w, "decode", "invalid JSON", http.StatusBadRequest)
		return
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		a.fail(w, "decode", "request must contain one JSON object", http.StatusBadRequest)
		return
	}
	if metric.Timestamp.IsZero() || metric.CPU < 0 || metric.CPU > 100 || metric.RPS < 0 {
		a.fail(w, "validate", "invalid timestamp, CPU or RPS", http.StatusBadRequest)
		return
	}

	select {
	case a.events <- metric:
		a.metrics.ingested.Inc()
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
	default:
		a.fail(w, "queue", "processing queue is full", http.StatusServiceUnavailable)
	}
}

func (a *app) analyze(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	data, err := a.redis.Get(ctx, "iot:latest_analysis").Bytes()
	if errors.Is(err, redis.Nil) {
		writeJSON(w, http.StatusOK, analytics.Snapshot{})
		return
	}
	if err != nil {
		a.fail(w, "cache", "analysis cache is unavailable", http.StatusServiceUnavailable)
		return
	}
	var result analytics.Snapshot
	if err := json.Unmarshal(data, &result); err != nil {
		a.fail(w, "cache", "invalid cached analysis", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *app) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *app) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := a.redis.Ping(ctx).Err(); err != nil {
		a.fail(w, "readiness", "Redis is unavailable", http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (a *app) runPublisher(done chan<- struct{}) {
	defer close(done)
	for metric := range a.events {
		data, err := json.Marshal(metric)
		if err != nil {
			a.metrics.errors.WithLabelValues("encode").Inc()
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		pipe := a.redis.Pipeline()
		pipe.Set(ctx, "iot:latest_metric", data, a.cfg.cacheTTL)
		pipe.LPush(ctx, a.cfg.redisQueue, data)
		_, err = pipe.Exec(ctx)
		cancel()
		if err != nil {
			a.metrics.errors.WithLabelValues("redis").Inc()
			a.log.Error("publish metric", "error", err)
		}
	}
}

func (a *app) consumeQueue(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	defer close(a.events)
	for {
		values, err := a.redis.BLPop(ctx, time.Second, a.cfg.redisQueue).Result()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, redis.Nil) {
				continue
			}
			a.metrics.errors.WithLabelValues("redis").Inc()
			a.log.Error("consume queue", "error", err)
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return
			}
			continue
		}
		if len(values) != 2 {
			continue
		}
		var metric analytics.Metric
		if err := json.Unmarshal([]byte(values[1]), &metric); err != nil {
			a.metrics.errors.WithLabelValues("decode").Inc()
			continue
		}
		select {
		case a.events <- metric:
		case <-ctx.Done():
			return
		}
	}
}

func (a *app) runAnalyzer(done chan<- struct{}) {
	defer close(done)
	for metric := range a.events {
		result := a.analyzer.Process(metric)
		a.metrics.current.Set(result.CurrentRPS)
		a.metrics.rolling.Set(result.RollingRPS)
		a.metrics.rate.Set(float64(result.Anomalies) / float64(result.Events))
		if result.Anomaly {
			a.metrics.anomalies.Inc()
			a.log.Warn("RPS anomaly", "rps", result.CurrentRPS, "mean", result.BaselineMean,
				"stddev", result.BaselineStdDev)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := a.cache(ctx, "iot:latest_analysis", result)
		cancel()
		if err != nil {
			a.metrics.errors.WithLabelValues("redis").Inc()
			a.log.Error("analysis cache", "error", err)
		}
	}
}

func (a *app) cache(ctx context.Context, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return a.redis.Set(ctx, key, data, a.cfg.cacheTTL).Err()
}

func (a *app) fail(w http.ResponseWriter, stage, message string, status int) {
	a.metrics.errors.WithLabelValues(stage).Inc()
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
