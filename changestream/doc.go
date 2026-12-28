// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

// Package changestream is the client and server stubs of horus's
// change stream (docs/cdc.md), generated from changestream.proto with protoc,
// protoc-gen-go and protoc-gen-go-grpc, and a Consumer that reconnects.
package changestream

//go:generate protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative changestream.proto
