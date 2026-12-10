package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"
)

func (s *Server) runMetricsPusher(ctx context.Context) {
	defer close(s.metricsDone)
	timer := time.NewTimer(s.cfg.MetricsPusherInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			started := time.Now()
			if err := s.pushMetricsOnce(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("metrics push failed", "error", err)
			}
			if elapsed := time.Since(started); elapsed > 5*time.Second {
				slog.Warn("metrics push was slow", "elapsed", elapsed)
			}
			timer.Reset(s.cfg.MetricsPusherInterval)
		}
	}
}

func (s *Server) pushMetricsOnce(ctx context.Context) error {
	s.updateGauges()
	global, err := s.metric.EncodeScope(false)
	if err != nil {
		return fmt.Errorf("encode global metrics: %w", err)
	}
	tenant, err := s.metric.EncodeScope(true)
	if err != nil {
		return fmt.Errorf("encode tenant metrics: %w", err)
	}
	type payload struct {
		label string
		body  []byte
	}
	items := []payload{{label: "global", body: global}, {label: "tenant", body: tenant}}
	results := make(chan error, len(items))
	var group sync.WaitGroup
	for _, item := range items {
		item := item
		group.Add(1)
		go func() {
			defer group.Done()
			if pushErr := s.pushMetricsPayload(ctx, item.body); pushErr != nil {
				results <- fmt.Errorf("%s metrics: %w", item.label, pushErr)
			}
		}()
	}
	group.Wait()
	close(results)
	errs := make([]error, 0, len(items))
	for result := range results {
		errs = append(errs, result)
	}
	return errors.Join(errs...)
}

func (s *Server) pushMetricsPayload(ctx context.Context, body []byte) error {
	target, err := url.Parse(s.cfg.MetricsPusherURL)
	if err != nil {
		return err
	}
	query := target.Query()
	for _, label := range s.cfg.MetricsPusherExtraLabels {
		query.Add("extra_label", label)
	}
	target.RawQuery = query.Encode()

	content := body
	if s.cfg.MetricsPusherCompress {
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		if _, err = writer.Write(body); err != nil {
			return err
		}
		if err = writer.Close(); err != nil {
			return err
		}
		content = compressed.Bytes()
	}
	requestCtx, cancel := context.WithTimeout(ctx, s.cfg.MetricsPusherTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, target.String(), bytes.NewReader(content))
	if err != nil {
		return err
	}
	request.Header.Set("content-type", "text/plain")
	if s.cfg.MetricsPusherCompress {
		request.Header.Set("content-encoding", "gzip")
	}
	if s.cfg.MetricsPusherAuth != "" {
		request.SetBasicAuth(s.cfg.MetricsPusherUser, s.cfg.MetricsPusherAuth)
	}
	client := &http.Client{Timeout: s.cfg.MetricsPusherTimeout}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return fmt.Errorf("HTTP status %d", response.StatusCode)
	}
	return nil
}
