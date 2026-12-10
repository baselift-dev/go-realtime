package observability

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// SetupTracing configures W3C propagation unconditionally and enables a trace
// exporter only when OTEL_TRACES_EXPORTER is explicitly configured. Supabase
// Realtime v2.111.1 also defaults its exporter to none.
func SetupTracing(ctx context.Context) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		slog.Warn("OpenTelemetry error", "error", err)
	}))

	exporterName := strings.TrimSpace(os.Getenv("OTEL_TRACES_EXPORTER"))
	if envBool("OTEL_SDK_DISABLED") || exporterName == "" || exporterName == "none" {
		return func(context.Context) error { return nil }, nil
	}

	exporter, err := newSpanExporter(ctx, exporterName)
	if err != nil {
		return nil, fmt.Errorf("configure OpenTelemetry trace exporter: %w", err)
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithHost(),
		resource.WithProcess(),
		resource.WithTelemetrySDK(),
		resource.WithAttributes(attribute.String("service.name", env("OTEL_SERVICE_NAME", "realtime"))),
	)
	if err != nil {
		_ = exporter.Shutdown(ctx)
		return nil, fmt.Errorf("configure OpenTelemetry resource: %w", err)
	}

	sampler, err := samplerFromEnv()
	if err != nil {
		_ = exporter.Shutdown(ctx)
		return nil, err
	}
	processorOptions, err := batchOptionsFromEnv()
	if err != nil {
		_ = exporter.Shutdown(ctx)
		return nil, err
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
		sdktrace.WithSpanProcessor(sdktrace.NewBatchSpanProcessor(exporter, processorOptions...)),
	)
	otel.SetTracerProvider(provider)
	return provider.Shutdown, nil
}

func newSpanExporter(ctx context.Context, name string) (sdktrace.SpanExporter, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "otlp":
		protocol := strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")))
		if protocol == "" {
			protocol = strings.ToLower(strings.TrimSpace(env("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")))
		}
		switch protocol {
		case "http/protobuf":
			return otlptracehttp.New(ctx)
		case "grpc":
			return otlptracegrpc.New(ctx)
		default:
			return nil, fmt.Errorf("unsupported OTEL exporter protocol %q", protocol)
		}
	case "console":
		return stdouttrace.New()
	default:
		return nil, fmt.Errorf("unsupported OTEL_TRACES_EXPORTER %q", name)
	}
}

func samplerFromEnv() (sdktrace.Sampler, error) {
	name := strings.ToLower(strings.TrimSpace(env("OTEL_TRACES_SAMPLER", "parentbased_always_on")))
	ratio := 1.0
	if name == "traceidratio" || name == "parentbased_traceidratio" {
		parsed, err := strconv.ParseFloat(strings.TrimSpace(env("OTEL_TRACES_SAMPLER_ARG", "1")), 64)
		if err != nil || parsed < 0 || parsed > 1 {
			return nil, fmt.Errorf("OTEL_TRACES_SAMPLER_ARG must be a number from 0 through 1")
		}
		ratio = parsed
	}
	switch name {
	case "always_on":
		return sdktrace.AlwaysSample(), nil
	case "always_off":
		return sdktrace.NeverSample(), nil
	case "traceidratio":
		return sdktrace.TraceIDRatioBased(ratio), nil
	case "parentbased_always_on":
		return sdktrace.ParentBased(sdktrace.AlwaysSample()), nil
	case "parentbased_always_off":
		return sdktrace.ParentBased(sdktrace.NeverSample()), nil
	case "parentbased_traceidratio":
		return sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio)), nil
	default:
		return nil, fmt.Errorf("unsupported OTEL_TRACES_SAMPLER %q", name)
	}
}

func batchOptionsFromEnv() ([]sdktrace.BatchSpanProcessorOption, error) {
	var options []sdktrace.BatchSpanProcessorOption
	if value, ok, err := positiveIntEnv("OTEL_BSP_SCHEDULE_DELAY"); err != nil {
		return nil, err
	} else if ok {
		options = append(options, sdktrace.WithBatchTimeout(time.Duration(value)*time.Millisecond))
	}
	if value, ok, err := positiveIntEnv("OTEL_BSP_EXPORT_TIMEOUT"); err != nil {
		return nil, err
	} else if ok {
		options = append(options, sdktrace.WithExportTimeout(time.Duration(value)*time.Millisecond))
	}
	queueSize, queueSet, err := positiveIntEnv("OTEL_BSP_MAX_QUEUE_SIZE")
	if err != nil {
		return nil, err
	}
	if queueSet {
		options = append(options, sdktrace.WithMaxQueueSize(queueSize))
	}
	batchSize, batchSet, err := positiveIntEnv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE")
	if err != nil {
		return nil, err
	}
	if batchSet {
		if queueSet && batchSize > queueSize {
			return nil, fmt.Errorf("OTEL_BSP_MAX_EXPORT_BATCH_SIZE must not exceed OTEL_BSP_MAX_QUEUE_SIZE")
		}
		options = append(options, sdktrace.WithMaxExportBatchSize(batchSize))
	}
	return options, nil
}

func positiveIntEnv(name string) (int, bool, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return 0, false, nil
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value <= 0 {
		return 0, false, fmt.Errorf("%s must be a positive integer", name)
	}
	return value, true, nil
}

func envBool(name string) bool {
	value, err := strconv.ParseBool(strings.TrimSpace(os.Getenv(name)))
	return err == nil && value
}

func env(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}
