package main

import (
	"fmt"
	"log"
	"os"

	"gopkg.in/confluentinc/confluent-kafka-go.v1/kafka"
)

func main() {
	csmr, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "rocky10:9092",
		"group.id":          "foo",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		log.Fatal(fmt.Errorf("could not get consumer, err: %s", err.Error()))
	}

	csmr.SubscribeTopics([]string{"topic1"}, nil)

	fmt.Println("started pooling ....")
	run := true
	for run == true {
		event := csmr.Poll(100)
		switch event.(type) {
		case *kafka.Message:
			fmt.Printf("got message: %v\n", event)
		case kafka.Error:
			fmt.Fprintf(os.Stderr, "%% Error: %v\n", event)
			run = false
		default:
			fmt.Printf("Ignored %v\n", event)
		}
	}

	csmr.Close()
}
