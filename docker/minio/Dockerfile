FROM golang:1.24.8-bookworm AS builder

ENV CGO_ENABLED=0
ENV GOBIN=/out
ENV GOMAXPROCS=2

RUN mkdir -p /out

RUN go install -p 2 \
    github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z

RUN go install -p 2 \
    github.com/minio/mc@RELEASE.2025-08-13T08-35-41Z

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/minio /usr/local/bin/minio
COPY --from=builder /out/mc /usr/local/bin/mc

RUN mkdir -p /data

EXPOSE 9000 9001

ENTRYPOINT ["minio"]

CMD ["server", "/data", "--console-address", ":9001"]