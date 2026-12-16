// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

type stubCartClient struct {
	pb.CartServiceClient
	items []*pb.CartItem
}

func (s stubCartClient) GetCart(context.Context, *pb.GetCartRequest, ...grpc.CallOption) (*pb.Cart, error) {
	return &pb.Cart{Items: s.items}, nil
}

type stubProductCatalogClient struct {
	pb.ProductCatalogServiceClient
}

func (stubProductCatalogClient) GetProduct(_ context.Context, req *pb.GetProductRequest, _ ...grpc.CallOption) (*pb.Product, error) {
	return &pb.Product{Id: req.GetId(), PriceUsd: &pb.Money{CurrencyCode: "USD", Units: 10}}, nil
}

type stubCurrencyClient struct {
	pb.CurrencyServiceClient
}

func (stubCurrencyClient) Convert(_ context.Context, req *pb.CurrencyConversionRequest, _ ...grpc.CallOption) (*pb.Money, error) {
	return &pb.Money{CurrencyCode: req.GetToCode(), Units: req.GetFrom().GetUnits(), Nanos: req.GetFrom().GetNanos()}, nil
}

// Regression test: carts with several distinct products must be accepted
// (d4fea4c8 rejected any cart with more than one product line).
func TestPrepareOrderAcceptsMultiProductCart(t *testing.T) {
	prevTracer := tracer
	tracer = noop.NewTracerProvider().Tracer("test")
	t.Cleanup(func() { tracer = prevTracer })

	items := []*pb.CartItem{
		{ProductId: "OLJCESPC7Z", Quantity: 1},
		{ProductId: "66VCHSJNUP", Quantity: 2},
		{ProductId: "1YMWWN1N4O", Quantity: 3},
	}
	cs := &checkout{
		cartSvcClient:           stubCartClient{items: items},
		productCatalogSvcClient: stubProductCatalogClient{},
		currencySvcClient:       stubCurrencyClient{},
		shippingSvcAddr:         "http://shipping.test",
		httpClient: &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"cost_usd":{"currency_code":"USD","units":5}}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		})},
	}

	prep, err := cs.prepareOrderItemsAndShippingQuoteFromCart(context.Background(), "user-1", "USD", &pb.Address{})
	if err != nil {
		t.Fatalf("prepareOrderItemsAndShippingQuoteFromCart() error = %v, want nil for a %d-product cart", err, len(items))
	}
	if got := len(prep.orderItems); got != len(items) {
		t.Errorf("order items = %d, want %d", got, len(items))
	}
}
