package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/eip-kafka-course/section09/internal/claimcheck"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestClaimCheck(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, claimcheck.Topic, 3))

	mc, err := claimcheck.NewClient()
	require.NoError(t, err, "MinIO must be running — uncomment the minio service in docker-compose.yml")
	require.NoError(t, claimcheck.EnsureBucket(ctx, mc, claimcheck.Bucket))

	// Produce: 1 MB of random bytes, uploaded then referenced.
	blob := make([]byte, 1024*1024)
	_, _ = rand.Read(blob)
	returnID := fmt.Sprintf("RET-test-%d", time.Now().UnixNano())
	key := returnID + "/photo.bin"
	require.NoError(t, claimcheck.Upload(ctx, mc, claimcheck.Bucket, key, blob, "application/octet-stream"))

	ref := claimcheck.Reference{ReturnID: returnID, S3Key: key, ContentType: "application/octet-stream", Size: len(blob)}
	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: claimcheck.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: []byte(returnID), Value: claimcheck.Marshal(ref)}))

	// Consume: read reference, fetch blob, assert byte-equal.
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: claimcheck.Topic,
		GroupID: fmt.Sprintf("claim-test-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()

	for {
		readCtx, readCancel := context.WithTimeout(ctx, 20*time.Second)
		m, err := r.ReadMessage(readCtx)
		readCancel()
		require.NoError(t, err)
		got, err := claimcheck.Unmarshal(m.Value)
		if err != nil {
			continue
		}
		if got.ReturnID != returnID {
			continue
		}
		downloaded, err := claimcheck.Download(ctx, mc, claimcheck.Bucket, got.S3Key)
		require.NoError(t, err)
		require.True(t, bytes.Equal(blob, downloaded), "downloaded blob must match uploaded")
		require.Less(t, len(m.Value), 1024, "kafka payload must be tiny — that's the whole point of claim check")
		return
	}
}
