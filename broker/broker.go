// Package broker містить спільну конфігурацію RabbitMQ та оголошення топології
// (черги, DLX), щоб Producer і Worker оголошували її однаково.
package broker

import (
	"fmt"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// TaskQueue — основна стійка черга завдань.
	TaskQueue = "video_tasks"
	// DLXExchange — обмінник відхилених повідомлень (Dead Letter Exchange).
	DLXExchange = "tasks_dlx"
	// DLQueue — черга, куди потрапляють відхилені повідомлення.
	DLQueue = "video_tasks_dlq"
	// DLRoutingKey — ключ маршрутизації між DLX та DLQ.
	DLRoutingKey = "dead_letter"
)

// URL повертає адресу брокера з env AMQP_URL або значення за замовчуванням.
func URL() string {
	if v := os.Getenv("AMQP_URL"); v != "" {
		return v
	}
	return "amqp://guest:guest@localhost:5672/"
}

// DeclareTopology оголошує DLX, чергу помилок та основну чергу з DLX-аргументами.
// Операції ідемпотентні: повторний виклик з тими ж параметрами нічого не змінює.
func DeclareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(DLXExchange, amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", DLXExchange, err)
	}
	if _, err := ch.QueueDeclare(DLQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %s: %w", DLQueue, err)
	}
	if err := ch.QueueBind(DLQueue, DLRoutingKey, DLXExchange, false, nil); err != nil {
		return fmt.Errorf("bind %s -> %s: %w", DLQueue, DLXExchange, err)
	}
	args := amqp.Table{
		"x-dead-letter-exchange":    DLXExchange,
		"x-dead-letter-routing-key": DLRoutingKey,
	}
	if _, err := ch.QueueDeclare(TaskQueue, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare queue %s: %w", TaskQueue, err)
	}
	return nil
}
