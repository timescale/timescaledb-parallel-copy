FROM golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868 AS base

WORKDIR /github.com/timescale/csv-importer

COPY ./go.mod go.mod
COPY ./go.sum go.sum
RUN go mod download

FROM base AS builder
COPY ./cmd cmd
COPY ./pkg pkg

RUN go build -o /bin/timescaledb-parallel-copy ./cmd/timescaledb-parallel-copy

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc AS release

COPY --from=builder /bin/timescaledb-parallel-copy /bin/timescaledb-parallel-copy

ENTRYPOINT [ "timescaledb-parallel-copy" ]
