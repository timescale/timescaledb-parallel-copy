FROM golang:1.27.4-alpine3.24@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS base

WORKDIR /github.com/timescale/csv-importer

COPY ./go.mod go.mod
COPY ./go.sum go.sum
RUN go mod download

FROM base AS builder
COPY ./cmd cmd
COPY ./pkg pkg

RUN go build -o /bin/timescaledb-parallel-copy ./cmd/timescaledb-parallel-copy

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS release

COPY --from=builder /bin/timescaledb-parallel-copy /bin/timescaledb-parallel-copy

ENTRYPOINT [ "timescaledb-parallel-copy" ]
