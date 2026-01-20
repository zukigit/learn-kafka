package main

import (
	"context"
	"fmt"
	"log"

	"gopkg.in/confluentinc/confluent-kafka-go.v1/kafka"
)

func main() {
	topic := "topic1"

	config := &kafka.ConfigMap{
		"bootstrap.servers": "rocky10:9092",
		"client.id":         "zuki_client",
		"acks":              "all",
	}

	client, err := kafka.NewAdminClient(config)
	if err != nil {
		log.Fatal(fmt.Errorf("client creation failed, err: %s", err.Error()))
	}
	defer client.Close()

	topicSpec := kafka.TopicSpecification{
		Topic:             topic,
		NumPartitions:     3,
		ReplicationFactor: 1,
	}

	_, err = client.CreateTopics(context.Background(), []kafka.TopicSpecification{topicSpec})
	if err != nil {
		log.Printf("CreateTopics warning (topic might already exist): %s", err.Error())
	}

	prdcr, err := kafka.NewProducer(config)
	if err != nil {
		log.Fatal(fmt.Errorf("could not get producer, err: %s", err.Error()))
	}
	defer prdcr.Close()

	// Delivery report handler for produced messages
	deliveryChan := make(chan kafka.Event)
	err = prdcr.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          []byte("hello world")},
		deliveryChan,
	)
	if err != nil {
		log.Fatal(fmt.Errorf("could not produce, err: %s", err.Error()))
	}

	// Wait for delivery report
	e := <-deliveryChan
	m := e.(*kafka.Message)

	if m.TopicPartition.Error != nil {
		log.Fatal(fmt.Errorf("delivery failed: %v", m.TopicPartition.Error))
	} else {
		fmt.Printf("Delivered message to topic %s [%d] at offset %v\n",
			*m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
	}

	// Wait for any outstanding messages to be delivered
	prdcr.Flush(15 * 1000)
	fmt.Println("Message sent successfully!")
}
