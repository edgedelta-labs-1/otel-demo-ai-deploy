// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import "testing"

// Regression: PlaceOrder's first increment of ordersByCurrency panicked with
// "assignment to entry in nil map" because the map was never initialized.
func TestOrdersByCurrencyFirstUseDoesNotPanic(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("first ordersByCurrency increment panicked: %v", r)
		}
	}()

	ordersByCurrencyMu.Lock()
	defer ordersByCurrencyMu.Unlock()
	before := ordersByCurrency["TEST"]
	ordersByCurrency["TEST"]++
	if got := ordersByCurrency["TEST"]; got != before+1 {
		t.Fatalf("ordersByCurrency[TEST] = %d, want %d", got, before+1)
	}
	delete(ordersByCurrency, "TEST")
}
