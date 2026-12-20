// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

// newExpressQuoteCheckout returns a checkout whose shipping client answers
// each /get-quote call with respond(n), where n is the 1-based call number.
func newExpressQuoteCheckout(t *testing.T, respond func(n int32) int) (*checkout, *atomic.Int32) {
	t.Helper()
	var logs bytes.Buffer
	prevLogger, prevTracer := logger, tracer
	logger = slog.New(slog.NewTextHandler(&logs, nil))
	tracer = noop.NewTracerProvider().Tracer("test")
	t.Cleanup(func() { logger, tracer = prevLogger, prevTracer })

	var calls atomic.Int32
	client := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		status := respond(calls.Add(1))
		return &http.Response{
			StatusCode: status,
			Body:       io.NopCloser(strings.NewReader(`{"cost_usd":{"currency_code":"USD","units":20}}`)),
			Header:     make(http.Header),
			Request:    req,
		}, nil
	})}
	return &checkout{shippingSvcAddr: "http://shipping.test", httpClient: client}, &calls
}

func TestQuoteExpressShipping(t *testing.T) {
	standard := &pb.Money{CurrencyCode: "USD", Units: 10}

	t.Run("success returns immediately without backoff", func(t *testing.T) {
		cs, calls := newExpressQuoteCheckout(t, func(int32) int { return http.StatusOK })
		start := time.Now()
		got := cs.quoteExpressShipping(context.Background(), &pb.Address{}, nil, standard)
		if elapsed := time.Since(start); elapsed >= expressQuoteBackoff {
			t.Errorf("elapsed = %v, want < %v", elapsed, expressQuoteBackoff)
		}
		if n := calls.Load(); n != 1 {
			t.Errorf("quote calls = %d, want 1", n)
		}
		if got.GetUnits() != 20 {
			t.Errorf("quote units = %d, want 20 (express)", got.GetUnits())
		}
	})

	t.Run("retries after failure and returns express quote", func(t *testing.T) {
		cs, calls := newExpressQuoteCheckout(t, func(n int32) int {
			if n == 1 {
				return http.StatusServiceUnavailable
			}
			return http.StatusOK
		})
		start := time.Now()
		got := cs.quoteExpressShipping(context.Background(), &pb.Address{}, nil, standard)
		if elapsed := time.Since(start); elapsed >= 2*expressQuoteBackoff {
			t.Errorf("elapsed = %v, want one backoff (< %v)", elapsed, 2*expressQuoteBackoff)
		}
		if n := calls.Load(); n != 2 {
			t.Errorf("quote calls = %d, want 2", n)
		}
		if got.GetUnits() != 20 {
			t.Errorf("quote units = %d, want 20 (express)", got.GetUnits())
		}
	})

	t.Run("all attempts fail falls back to standard without trailing backoff", func(t *testing.T) {
		cs, calls := newExpressQuoteCheckout(t, func(int32) int { return http.StatusServiceUnavailable })
		start := time.Now()
		got := cs.quoteExpressShipping(context.Background(), &pb.Address{}, nil, standard)
		want := time.Duration(expressQuoteAttempts-1) * expressQuoteBackoff
		if elapsed := time.Since(start); elapsed >= want+expressQuoteBackoff {
			t.Errorf("elapsed = %v, want < %v", elapsed, want+expressQuoteBackoff)
		}
		if n := calls.Load(); n != expressQuoteAttempts {
			t.Errorf("quote calls = %d, want %d", n, expressQuoteAttempts)
		}
		if got != standard {
			t.Errorf("quote = %v, want standard fallback", got)
		}
	})

	t.Run("context cancellation stops backoff and falls back", func(t *testing.T) {
		cs, calls := newExpressQuoteCheckout(t, func(int32) int { return http.StatusServiceUnavailable })
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		got := cs.quoteExpressShipping(ctx, &pb.Address{}, nil, standard)
		if elapsed := time.Since(start); elapsed >= expressQuoteBackoff {
			t.Errorf("elapsed = %v, want < %v", elapsed, expressQuoteBackoff)
		}
		if n := calls.Load(); n != 1 {
			t.Errorf("quote calls = %d, want 1", n)
		}
		if got != standard {
			t.Errorf("quote = %v, want standard fallback", got)
		}
	})
}
