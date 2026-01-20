package main

import (
	"fmt"
	"log"

	"gopkg.in/confluentinc/confluent-kafka-go.v1/kafka"
)

func main() {
	prdcr, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "rocky10:9092",
		"client.id":         "zuki_client",
		"acks":              "all",
	})
	if err != nil {
		log.Fatal(fmt.Errorf("could not get producer, err: %s", err.Error()))
	}

	topic := "topic1"

	err = prdcr.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          []byte("hello world")},
		nil,
	)
	if err != nil {
		log.Fatal(fmt.Errorf("could not produce, err: %s", err.Error()))
	}
}
