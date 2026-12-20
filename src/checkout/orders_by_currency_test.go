// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"sync"
	"testing"
)

// TestOrdersByCurrencyInitialized guards against the PlaceOrder panic
// "assignment to entry in nil map" when ordersByCurrency is declared but not initialized.
func TestOrdersByCurrencyInitialized(t *testing.T) {
	if ordersByCurrency == nil {
		t.Fatal("ordersByCurrency must be initialized; PlaceOrder writes to it")
	}

	const currency = "TEST-REGRESSION"
	const n = 50

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Mirrors the increment in (*checkout).PlaceOrder.
			ordersByCurrencyMu.Lock()
			ordersByCurrency[currency]++
			ordersByCurrencyMu.Unlock()
		}()
	}
	wg.Wait()

	ordersByCurrencyMu.Lock()
	defer ordersByCurrencyMu.Unlock()
	if got := ordersByCurrency[currency]; got != n {
		t.Fatalf("ordersByCurrency[%q] = %d, want %d", currency, got, n)
	}
	delete(ordersByCurrency, currency)
}
