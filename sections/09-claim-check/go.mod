module github.com/eip-kafka-course/section09

go 1.22

require (
	github.com/eip-kafka-course/shared v0.0.0
	github.com/minio/minio-go/v7 v7.0.74
	github.com/segmentio/kafka-go v0.4.47
	github.com/stretchr/testify v1.9.0
)

replace github.com/eip-kafka-course/shared => ../../shared
