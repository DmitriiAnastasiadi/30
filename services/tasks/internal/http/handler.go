package http

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"pz14-rabbitmq/internal/jobs"
	"pz14-rabbitmq/services/tasks/internal/amqp"

	"github.com/google/uuid"
)

type taskRequest struct {
	TaskID string `json:"task_id"`
}

type response struct {
	Status string `json:"status"`
	TaskID string `json:"task_id"`
}

type Handler struct {
	publisher *amqp.Publisher
}

func NewHandler(publisher *amqp.Publisher) *Handler {
	return &Handler{publisher: publisher}
}

func (h *Handler) ProcessTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var req taskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		log.Printf("invalid request body: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	req.TaskID = strings.TrimSpace(req.TaskID)
	if req.TaskID == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	job := jobs.TaskJob{
		Job:       "process_task",
		TaskID:    req.TaskID,
		Attempt:   1,
		MessageID: uuid.NewString(),
	}

	if err := h.publisher.PublishJob("task_jobs", job); err != nil {
		log.Printf("publish error: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(response{Status: "accepted", TaskID: req.TaskID})
}
