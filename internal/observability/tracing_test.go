package observability

import (
	"context"
	"testing"
)

func TestSetupTracingDefaultsToNoExporter(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "")
	shutdown, err := SetupTracing(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestSamplerFromEnv(t *testing.T) {
	t.Setenv("OTEL_TRACES_SAMPLER", "parentbased_traceidratio")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.25")
	if _, err := samplerFromEnv(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "1.25")
	if _, err := samplerFromEnv(); err == nil {
		t.Fatal("expected an invalid ratio to fail")
	}
	t.Setenv("OTEL_TRACES_SAMPLER", "not-a-sampler")
	if _, err := samplerFromEnv(); err == nil {
		t.Fatal("expected an unsupported sampler to fail")
	}
}

func TestBatchOptionsFromEnv(t *testing.T) {
	t.Setenv("OTEL_BSP_MAX_QUEUE_SIZE", "10")
	t.Setenv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "11")
	if _, err := batchOptionsFromEnv(); err == nil {
		t.Fatal("expected batch size greater than queue size to fail")
	}
	t.Setenv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "5")
	t.Setenv("OTEL_BSP_SCHEDULE_DELAY", "100")
	t.Setenv("OTEL_BSP_EXPORT_TIMEOUT", "200")
	if options, err := batchOptionsFromEnv(); err != nil || len(options) != 4 {
		t.Fatalf("unexpected options=%d err=%v", len(options), err)
	}
}
