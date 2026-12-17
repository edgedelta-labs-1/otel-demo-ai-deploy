// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

type fakeCart struct {
	pb.CartServiceClient
	items []*pb.CartItem
}

func (f *fakeCart) GetCart(context.Context, *pb.GetCartRequest, ...grpc.CallOption) (*pb.Cart, error) {
	return &pb.Cart{Items: f.items}, nil
}

type fakeCatalog struct{ pb.ProductCatalogServiceClient }

func (fakeCatalog) GetProduct(_ context.Context, req *pb.GetProductRequest, _ ...grpc.CallOption) (*pb.Product, error) {
	return &pb.Product{Id: req.GetId(), PriceUsd: &pb.Money{CurrencyCode: "USD", Units: 10}}, nil
}

type fakeCurrency struct{ pb.CurrencyServiceClient }

func (fakeCurrency) Convert(_ context.Context, req *pb.CurrencyConversionRequest, _ ...grpc.CallOption) (*pb.Money, error) {
	m := *req.GetFrom()
	m.CurrencyCode = req.GetToCode()
	return &m, nil
}

// Regression test: d4fea4c8 capped orders at one product line, so every
// multi-product cart failed PlaceOrder with gRPC INTERNAL.
func TestPrepareOrderItemsAllowsMultipleProductLines(t *testing.T) {
	prevTracer := tracer
	tracer = noop.NewTracerProvider().Tracer("test")
	t.Cleanup(func() { tracer = prevTracer })

	shipping := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cost_usd":{"currency_code":"USD","units":5}}`))
	}))
	defer shipping.Close()

	items := []*pb.CartItem{
		{ProductId: "OLJCESPC7Z", Quantity: 1},
		{ProductId: "66VCHSJNUP", Quantity: 2},
		{ProductId: "1YMWWN1N4O", Quantity: 3},
	}
	cs := &checkout{
		shippingSvcAddr:         shipping.URL,
		httpClient:              shipping.Client(),
		cartSvcClient:           &fakeCart{items: items},
		productCatalogSvcClient: fakeCatalog{},
		currencySvcClient:       fakeCurrency{},
	}

	prep, err := cs.prepareOrderItemsAndShippingQuoteFromCart(context.Background(), "user-1", "USD", &pb.Address{})
	if err != nil {
		t.Fatalf("multi-product cart rejected: %v", err)
	}
	if got := len(prep.orderItems); got != len(items) {
		t.Fatalf("expected %d order items, got %d", len(items), got)
	}
	if got := len(prep.cartItems); got != len(items) {
		t.Fatalf("expected %d cart items, got %d", len(items), got)
	}
}
