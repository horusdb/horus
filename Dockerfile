# Copyright 2026 horusdb
# SPDX-License-Identifier: Apache-2.0

# horus server image: the horus binary on a minimal base.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/horus ./cmd/horus

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/horus /usr/local/bin/horus
# CQL, internode, management API, change streams (-change-stream-addr)
EXPOSE 9042 7000 7199 9142
VOLUME /var/lib/horus
ENTRYPOINT ["/usr/local/bin/horus", "-data-dir=/var/lib/horus"]
