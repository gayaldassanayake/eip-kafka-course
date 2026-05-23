# Section 09 — Claim Check

> EIP: **Claim Check**

## Scenario

A customer files a return request that includes a 20 MB photo of the damaged product. Kafka's default per-record limit is 1 MB; bumping it for one workflow is a smell that punishes every other consumer of every broker. The **Claim Check** pattern:

1. The producer stores the blob in object storage (MinIO here, S3 in production).
2. It publishes only the **reference** — `{returnId, s3Key, contentType}` — to Kafka.
3. The consumer reads the reference, fetches the blob.

The "claim check" analogy: at a coat-check counter you hand over the coat and get back a tiny ticket. The ticket goes through your system; the coat stays put.

## Setup

Uncomment the `minio` service in the root `docker-compose.yml`, then:

```bash
make restart
# MinIO console at http://localhost:9001  (minioadmin / minioadmin)
```

The test creates the bucket if needed.

## What you'll learn

- Where Kafka's blob limit becomes a real constraint
- Producer-side / consumer-side responsibilities for object lifecycle
- Hidden gotchas: object retention vs. Kafka retention

## Acceptance criteria

- Producer uploads a ~1 MB blob to MinIO and publishes a reference event.
- Consumer reads the reference and downloads the blob, asserts byte-equal.

## Topics

```
return-requests   (3 partitions)
```

## Your task

- `internal/claimcheck/store.go` — `Upload(ctx, key, []byte) error` and `Download(ctx, key) ([]byte, error)` using MinIO
- `cmd/producer/main.go` — generate a blob, upload, publish reference
- `cmd/consumer/main.go` — read reference, download, log size
