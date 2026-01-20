package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"gopkg.in/confluentinc/confluent-kafka-go.v1/kafka"
)

func main() {
	csmr, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  "rocky10:9092",
		"group.id":           "foo",
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false, // Manual commit for more control
	})
	if err != nil {
		log.Fatal(fmt.Errorf("could not get consumer, err: %s", err.Error()))
	}
	defer csmr.Close()

	err = csmr.SubscribeTopics([]string{"topic1"}, nil)
	if err != nil {
		log.Fatal(fmt.Errorf("could not subscribe topics, err: %s", err.Error()))
	}

	// Set up a channel for handling Ctrl+C, etc
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("Started consumer...")
	run := true
	for run == true {
		select {
		case sig := <-sigchan:
			fmt.Printf("Caught signal %v: terminating\n", sig)
			run = false
		default:
			event := csmr.Poll(1000)
			if event == nil {
				continue
			}

			switch e := event.(type) {
			case *kafka.Message:
				fmt.Printf("Received message: %s\n", string(e.Value))
				fmt.Printf("Topic: %s, Partition: %d, Offset: %d\n",
					*e.TopicPartition.Topic, e.TopicPartition.Partition, e.TopicPartition.Offset)
			case kafka.Error:
				fmt.Fprintf(os.Stderr, "%% Error: %v\n", e)
				if e.Code() == kafka.ErrAllBrokersDown {
					run = false
				}
			default:
				fmt.Printf("Ignored event: %v\n", e)
			}
		}
	}
}
