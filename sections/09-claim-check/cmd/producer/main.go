package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section09/internal/claimcheck"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	mc, err := claimcheck.NewClient()
	if err != nil {
		log.Fatalf("minio: %v", err)
	}
	if err := claimcheck.EnsureBucket(ctx, mc, claimcheck.Bucket); err != nil {
		log.Fatalf("bucket: %v", err)
	}

	// 1 MB fake "photo".
	blob := make([]byte, 1024*1024)
	_, _ = rand.Read(blob)

	returnID := fmt.Sprintf("RET-%d", time.Now().Unix())
	key := returnID + "/photo.bin"
	if err := claimcheck.Upload(ctx, mc, claimcheck.Bucket, key, blob, "application/octet-stream"); err != nil {
		log.Fatalf("upload: %v", err)
	}
	log.Printf("uploaded %s (%d bytes)", key, len(blob))

	ref := claimcheck.Reference{ReturnID: returnID, S3Key: key, ContentType: "application/octet-stream", Size: len(blob)}
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: claimcheck.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(returnID), Value: claimcheck.Marshal(ref)}); err != nil {
		log.Fatalf("publish: %v", err)
	}
	log.Printf("published reference for %s", returnID)
}
