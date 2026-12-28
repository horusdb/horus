// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

// The benchmark is a module of its own, so that the server does not depend on
// the clients of what it is compared with.
module github.com/horusdb/horus/bench

go 1.27.0

require (
	github.com/apache/cassandra-gocql-driver/v2 v2.2.0
	github.com/go-sql-driver/mysql v1.11.0
	github.com/horusdb/horus v0.0.0
	github.com/stretchr/testify v1.12.1
	google.golang.org/grpc v1.86.0
	vitess.io/vitess v0.24.6
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/planetscale/vtprotobuf v0.6.1-0.20250313105119-ba97887b0a25 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
)

replace github.com/horusdb/horus => ../
