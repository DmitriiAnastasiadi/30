package consumer

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"pz14-rabbitmq/internal/jobs"
	publisherpkg "pz14-rabbitmq/services/worker/internal/amqp"
	"pz14-rabbitmq/services/worker/internal/store"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	mainQueue   = "task_jobs"
	dlqQueue    = "task_jobs_dlq"
	maxAttempts = 3
)

type Worker struct {
	conn      *amqp.Connection
	publisher *publisherpkg.Publisher
	store     *store.ProcessedStore
}

func NewWorker(conn *amqp.Connection) (*Worker, error) {
	publisher := publisherpkg.NewPublisher(conn)
	return &Worker{
		conn:      conn,
		publisher: publisher,
		store:     store.NewProcessedStore(),
	}, nil
}

func (w *Worker) Run() error {
	ch, err := w.conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := w.declareQueues(ch); err != nil {
		return err
	}

	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}

	msgs, err := ch.Consume(
		mainQueue,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	forever := make(chan struct{})
	go func() {
		for d := range msgs {
			w.handleMessage(d)
		}
		close(forever)
	}()

	<-forever
	return nil
}

func (w *Worker) declareQueues(ch *amqp.Channel) error {
	if _, err := ch.QueueDeclare(
		dlqQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}

	if _, err := ch.QueueDeclare(
		mainQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}

	return nil
}

func (w *Worker) handleMessage(d amqp.Delivery) {
	var job jobs.TaskJob
	if err := json.Unmarshal(d.Body, &job); err != nil {
		log.Printf("invalid message body: %v", err)
		_ = d.Ack(false)
		return
	}

	if w.store.Exists(job.MessageID) {
		log.Printf("message %s already processed, ack", job.MessageID)
		_ = d.Ack(false)
		return
	}

	log.Printf("received job task_id=%s attempt=%d message_id=%s", job.TaskID, job.Attempt, job.MessageID)
	if err := w.processTask(job); err != nil {
		log.Printf("processing failed: %v", err)
		w.handleRetry(d, job)
		return
	}

	w.store.MarkDone(job.MessageID)
	log.Printf("task %s processed successfully", job.TaskID)
	_ = d.Ack(false)
}

func (w *Worker) processTask(job jobs.TaskJob) error {
	// Имитация тяжёлой задачи.
	time.Sleep(2 * time.Second)

	if strings.HasPrefix(job.TaskID, "t_fail") || job.TaskID == "t_fail" {
		return fmt.Errorf("simulated processing error")
	}

	return nil
}

func (w *Worker) handleRetry(d amqp.Delivery, job jobs.TaskJob) {
	job.Attempt++
	if job.Attempt <= maxAttempts {
		if err := w.publisher.PublishJob(mainQueue, job); err != nil {
			log.Printf("retry publish error: %v", err)
		}
		log.Printf("retrying task %s attempt %d", job.TaskID, job.Attempt)
		_ = d.Ack(false)
		return
	}

	if err := w.publisher.PublishJob(dlqQueue, job); err != nil {
		log.Printf("dlq publish error: %v", err)
	}
	log.Printf("task %s moved to DLQ after %d attempts", job.TaskID, job.Attempt)
	_ = d.Ack(false)
}
