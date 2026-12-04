// Worker — фоновий обробник черги video_tasks з пулом горутин, QoS prefetch,
// ручними підтвердженнями (ACK/NACK) та Graceful Shutdown.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"media-pipeline/broker"
	"media-pipeline/model"

	amqp "github.com/rabbitmq/amqp091-go"
)

const consumerTag = "media-worker"

func main() {
	poolSize := flag.Int("workers", 3, "кількість горутин-обробників у пулі")
	prefetch := flag.Int("prefetch", 3, "QoS prefetch count (максимум непідтверджених повідомлень)")
	workTime := flag.Duration("work", 1*time.Second, "імітована тривалість обробки одного завдання")
	flag.Parse()

	url := broker.URL()
	log.Printf("[WORKER] Connecting to RabbitMQ at %s...", url)
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("[WORKER] dial: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("[WORKER] channel: %v", err)
	}
	defer ch.Close()

	log.Printf("[WORKER] Successfully connected. Declaring queues and DLX binding...")
	if err := broker.DeclareTopology(ch); err != nil {
		log.Fatalf("[WORKER] %v", err)
	}

	if err := ch.Qos(*prefetch, 0, false); err != nil {
		log.Fatalf("[WORKER] qos: %v", err)
	}

	msgs, err := ch.Consume(
		broker.TaskQueue,
		consumerTag,
		false, // autoAck = false: лише ручні підтвердження
		false, // exclusive
		false, // noLocal
		false, // noWait
		nil,
	)
	if err != nil {
		log.Fatalf("[WORKER] consume: %v", err)
	}

	log.Printf("[WORKER] Starting Worker Pool with %d concurrent goroutines (QoS Prefetch=%d)...", *poolSize, *prefetch)

	var wg sync.WaitGroup
	for i := 1; i <= *poolSize; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runWorker(id, msgs, *workTime)
		}(i)
	}

	// Помилка з'єднання з брокером також має зупинити сервіс.
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)

	select {
	case s := <-sigs:
		log.Printf("[WORKER] Received signal %v. Graceful shutdown: stop consuming, finish in-flight tasks...", s)
		// Cancel зупиняє нові доставки та закриває канал msgs, тож горутини
		// завершать поточне завдання і вийдуть з циклу range.
		if err := ch.Cancel(consumerTag, false); err != nil {
			log.Printf("[WORKER] cancel consumer: %v", err)
		}
	case amqpErr := <-connClosed:
		log.Printf("[WORKER] Connection to broker lost: %v", amqpErr)
	}

	wg.Wait()
	log.Printf("[WORKER] All goroutines finished. Bye.")
}

// runWorker вичитує доставки із загального каналу, поки його не закрито.
func runWorker(id int, msgs <-chan amqp.Delivery, workTime time.Duration) {
	prefix := fmt.Sprintf("[WORKER-%d]", id)
	for msg := range msgs {
		handle(prefix, msg, workTime)
	}
	log.Printf("%s Delivery channel closed, goroutine exits", prefix)
}

func handle(prefix string, msg amqp.Delivery, workTime time.Duration) {
	var task model.VideoTask
	if err := json.Unmarshal(msg.Body, &task); err != nil {
		log.Printf("%s Received task ID=%s (Malformed payload detected)", prefix, msg.MessageId)
		log.Printf("%s [ERROR] Unmarshaling failed: %v -> Sending NACK (requeue=false) to DLX", prefix, err)
		reject(prefix, msg)
		return
	}

	log.Printf("%s Received task ID=%s Filename=%q Res=%q", prefix, task.ID, task.Filename, task.Resolution)

	if err := task.Validate(); err != nil {
		log.Printf("%s [ERROR] Validation failed: %v -> Sending NACK (requeue=false) to DLX", prefix, err)
		reject(prefix, msg)
		return
	}

	// Імітація ресурсомісткого транскодування.
	time.Sleep(workTime)

	if err := msg.Ack(false); err != nil {
		log.Printf("%s [ERROR] ACK failed for task ID=%s: %v", prefix, task.ID, err)
		return
	}
	log.Printf("%s [DONE] Task ID=%s processed successfully -> Sending ACK", prefix, task.ID)
}

// reject відхиляє повідомлення без повернення у чергу: брокер перенаправить його в DLX.
func reject(prefix string, msg amqp.Delivery) {
	if err := msg.Nack(false, false); err != nil {
		log.Printf("%s [ERROR] NACK failed: %v", prefix, err)
	}
}
