package observability

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
)

const (
	logflarePath         = "/logs/elixir/logger"
	logflareQueueSize    = 10_000
	logflareBatchSize    = 50
	logflareFlushPeriod  = time.Second
	logflareRequestLimit = 30 * time.Second
)

type LoggingConfig struct {
	Level            string
	Engine           string
	LogflareURL      string
	LogflareAPIKey   string
	LogflareSourceID string
}

func SetupLogging(config LoggingConfig) (func(context.Context) error, error) {
	level, err := parseSlogLevel(config.Level)
	if err != nil {
		return nil, err
	}
	if config.Engine != "logflare" {
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})))
		return func(context.Context) error { return nil }, nil
	}
	core := newLogflareCore(config.LogflareURL, config.LogflareAPIKey, config.LogflareSourceID, logflareBatchSize, logflareFlushPeriod)
	slog.SetDefault(slog.New(&logflareHandler{core: core, level: level}))
	return core.shutdown, nil
}

func parseSlogLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug":
		return slog.LevelDebug, nil
	case "", "info", "notice":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error", "critical", "alert", "emergency":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid log level %q", value)
	}
}

type logflareEvent map[string]any

type logflareCore struct {
	endpoint  string
	apiKey    string
	sourceID  string
	client    *http.Client
	queue     chan logflareEvent
	cancel    context.CancelFunc
	done      chan struct{}
	closed    atomic.Bool
	batchSize int
	period    time.Duration
}

func newLogflareCore(baseURL, apiKey, sourceID string, batchSize int, period time.Duration) *logflareCore {
	ctx, cancel := context.WithCancel(context.Background())
	core := &logflareCore{
		endpoint: strings.TrimRight(baseURL, "/") + logflarePath,
		apiKey:   apiKey, sourceID: sourceID,
		client: &http.Client{Timeout: logflareRequestLimit},
		queue:  make(chan logflareEvent, logflareQueueSize),
		cancel: cancel, done: make(chan struct{}), batchSize: batchSize, period: period,
	}
	go core.run(ctx)
	return core
}

func (c *logflareCore) enqueue(event logflareEvent) {
	if c.closed.Load() {
		return
	}
	select {
	case c.queue <- event:
	default:
		// Match the native backend's bounded-cache intent: retain recent logs
		// when the remote service falls behind.
		select {
		case <-c.queue:
		default:
		}
		select {
		case c.queue <- event:
		default:
		}
	}
}

func (c *logflareCore) run(ctx context.Context) {
	defer close(c.done)
	ticker := time.NewTicker(c.period)
	defer ticker.Stop()
	batch := make([]logflareEvent, 0, c.batchSize)
	flush := func(sendCtx context.Context) {
		if len(batch) == 0 {
			return
		}
		if err := c.send(sendCtx, batch); err != nil {
			fmt.Fprintf(os.Stderr, "Logflare log delivery failed: %v\n", err)
		}
		batch = batch[:0]
	}
	for {
		select {
		case event := <-c.queue:
			batch = append(batch, event)
			if len(batch) >= c.batchSize {
				flush(ctx)
			}
		case <-ticker.C:
			flush(ctx)
		case <-ctx.Done():
			for {
				select {
				case event := <-c.queue:
					batch = append(batch, event)
					if len(batch) >= c.batchSize {
						flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						flush(flushCtx)
						cancel()
					}
				default:
					flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					flush(flushCtx)
					cancel()
					return
				}
			}
		}
	}
}

func (c *logflareCore) send(ctx context.Context, events []logflareEvent) error {
	body, err := encodeBERT(map[string]any{"batch": anySlice(events), "source": c.sourceID})
	if err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			delay := 500 * time.Millisecond * time.Duration(1<<(attempt-1))
			if delay > 4*time.Second {
				delay = 4 * time.Second
			}
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return errors.Join(lastErr, ctx.Err())
			}
		}
		request, requestErr := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
		if requestErr != nil {
			return requestErr
		}
		request.Header.Set("content-type", "application/bert")
		request.Header.Set("x-api-key", c.apiKey)
		response, requestErr := c.client.Do(request)
		if requestErr != nil {
			lastErr = requestErr
			continue
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode >= 200 && response.StatusCode < 500 {
			return nil
		}
		lastErr = fmt.Errorf("Logflare returned status %d", response.StatusCode)
	}
	return lastErr
}

func (c *logflareCore) shutdown(ctx context.Context) error {
	if c.closed.CompareAndSwap(false, true) {
		c.cancel()
	}
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type logflareHandler struct {
	core   *logflareCore
	level  slog.Level
	attrs  []slog.Attr
	groups []string
}

func (h *logflareHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level
}

func (h *logflareHandler) Handle(ctx context.Context, record slog.Record) error {
	metadata := map[string]any{}
	for _, attr := range h.attrs {
		addLogAttr(metadata, h.groups, attr)
	}
	record.Attrs(func(attr slog.Attr) bool {
		addLogAttr(metadata, h.groups, attr)
		return true
	})
	spanContext := trace.SpanContextFromContext(ctx)
	if spanContext.IsValid() {
		metadata["trace_id"] = spanContext.TraceID().String()
		metadata["span_id"] = spanContext.SpanID().String()
	}
	hostname, _ := os.Hostname()
	metadata["level"] = record.Level.String()
	metadata["context"] = map[string]any{
		"pid": os.Getpid(),
		"vm":  map[string]any{"node": hostname, "runtime": runtime.Version()},
	}
	timestamp := record.Time
	if timestamp.IsZero() {
		timestamp = time.Now()
	}
	h.core.enqueue(logflareEvent{
		"timestamp": timestamp.UTC().Format("2006-01-02T15:04:05.000000Z"),
		"message":   record.Message,
		"metadata":  metadata,
	})
	return nil
}

func (h *logflareHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clone := *h
	clone.attrs = append(append([]slog.Attr(nil), h.attrs...), attrs...)
	return &clone
}

func (h *logflareHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	clone := *h
	clone.groups = append(append([]string(nil), h.groups...), name)
	return &clone
}

func addLogAttr(metadata map[string]any, groups []string, attr slog.Attr) {
	attr.Value = attr.Value.Resolve()
	if attr.Equal(slog.Attr{}) {
		return
	}
	target := metadata
	for _, group := range groups {
		nested, ok := target[group].(map[string]any)
		if !ok {
			nested = map[string]any{}
			target[group] = nested
		}
		target = nested
	}
	if attr.Value.Kind() == slog.KindGroup {
		nested := map[string]any{}
		for _, child := range attr.Value.Group() {
			addLogAttr(nested, nil, child)
		}
		target[attr.Key] = nested
		return
	}
	target[attr.Key] = slogValue(attr.Value)
}

func slogValue(value slog.Value) any {
	switch value.Kind() {
	case slog.KindBool:
		return value.Bool()
	case slog.KindDuration:
		return int64(value.Duration())
	case slog.KindFloat64:
		return value.Float64()
	case slog.KindInt64:
		return value.Int64()
	case slog.KindString:
		return value.String()
	case slog.KindTime:
		return value.Time().UTC().Format(time.RFC3339Nano)
	case slog.KindUint64:
		return value.Uint64()
	case slog.KindAny:
		return safeLogValue(value.Any(), 0)
	default:
		return value.String()
	}
}

func safeLogValue(value any, depth int) any {
	if depth > 8 || value == nil {
		return nil
	}
	if err, ok := value.(error); ok {
		return err.Error()
	}
	if stringer, ok := value.(fmt.Stringer); ok {
		return stringer.String()
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		return safeLogValue(rv.Elem().Interface(), depth+1)
	}
	switch rv.Kind() {
	case reflect.Map:
		result := map[string]any{}
		iterator := rv.MapRange()
		for iterator.Next() {
			result[fmt.Sprint(iterator.Key().Interface())] = safeLogValue(iterator.Value().Interface(), depth+1)
		}
		return result
	case reflect.Slice, reflect.Array:
		result := make([]any, rv.Len())
		for index := range result {
			result[index] = safeLogValue(rv.Index(index).Interface(), depth+1)
		}
		return result
	case reflect.Bool:
		return rv.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint()
	case reflect.Float32, reflect.Float64:
		return rv.Float()
	case reflect.String:
		return rv.String()
	default:
		return fmt.Sprint(value)
	}
}

func anySlice[T ~map[string]any](values []T) []any {
	result := make([]any, len(values))
	for index, value := range values {
		result[index] = map[string]any(value)
	}
	return result
}
