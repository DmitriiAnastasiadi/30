package main

import (
	"fmt"
	"log"
	"net/http"
	"os"

	publisherpkg "pz14-rabbitmq/services/tasks/internal/amqp"
	taskhttp "pz14-rabbitmq/services/tasks/internal/http"

	amqpRabbit "github.com/rabbitmq/amqp091-go"
)

func main() {
	rabbitURL := getEnv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")
	httpPort := getEnv("HTTP_PORT", "8082")

	conn, err := amqpRabbit.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	publisher := publisherpkg.NewPublisher(conn)
	handler := taskhttp.NewHandler(publisher)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/jobs/process-task", handler.ProcessTask)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	serverAddr := fmt.Sprintf(":%s", httpPort)
	log.Printf("HTTP server started on %s", serverAddr)
	if err := http.ListenAndServe(serverAddr, mux); err != nil {
		log.Fatalf("http server failed: %v", err)
	}
}

func getEnv(name, fallback string) string {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	return value
}
