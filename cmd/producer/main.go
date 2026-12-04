// Producer публікує завдання VideoTask у стійку чергу video_tasks.
//
// Приклади:
//
//	go run ./cmd/producer                         # 5 коректних завдань
//	go run ./cmd/producer -n 9 -bad 2 -badres 1   # + 2 пошкоджені JSON та 1 з непідтримуваною роздільністю
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"media-pipeline/broker"
	"media-pipeline/model"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

var demoFiles = []string{"keynote.mp4", "intro.mov", "lecture.mkv", "trailer.mp4", "webinar.webm"}
var demoResolutions = []string{"1080p", "720p", "480p", "360p"}

// message — підготовлене до публікації повідомлення.
type message struct {
	id   string
	body []byte
	desc string
}

func main() {
	count := flag.Int("n", 5, "кількість коректних завдань")
	bad := flag.Int("bad", 0, "кількість повідомлень з пошкодженим JSON")
	badRes := flag.Int("badres", 0, "кількість завдань з непідтримуваною роздільною здатністю")
	file := flag.String("file", "", "назва файлу (за замовчуванням — демонстраційні назви)")
	res := flag.String("res", "", "роздільна здатність (за замовчуванням — демонстраційні значення)")
	flag.Parse()

	url := broker.URL()
	log.Printf("[PRODUCER] Connecting to RabbitMQ at %s...", url)
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("[PRODUCER] dial: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("[PRODUCER] channel: %v", err)
	}
	defer ch.Close()

	if err := broker.DeclareTopology(ch); err != nil {
		log.Fatalf("[PRODUCER] %v", err)
	}

	// Publisher confirms: брокер підтверджує, що прийняв (і для persistent — записав) повідомлення.
	if err := ch.Confirm(false); err != nil {
		log.Fatalf("[PRODUCER] confirm mode: %v", err)
	}

	msgs := buildMessages(*count, *bad, *badRes, *file, *res)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	published := 0
	for _, m := range msgs {
		conf, err := ch.PublishWithDeferredConfirmWithContext(ctx,
			"",               // default exchange: routing key == ім'я черги
			broker.TaskQueue, // routing key
			true,             // mandatory: повернути, якщо маршрут не знайдено
			false,            // immediate
			amqp.Publishing{
				ContentType:  "application/json",
				DeliveryMode: amqp.Persistent,
				MessageId:    m.id,
				Timestamp:    time.Now(),
				Body:         m.body,
			})
		if err != nil {
			log.Fatalf("[PRODUCER] publish %s: %v", m.id, err)
		}
		ok, err := conf.WaitContext(ctx)
		if err != nil || !ok {
			log.Fatalf("[PRODUCER] broker did not confirm %s (ack=%v, err=%v)", m.id, ok, err)
		}
		published++
		log.Printf("[PRODUCER] Published task ID=%s %s (confirmed)", m.id, m.desc)
	}
	log.Printf("[PRODUCER] Done: %d message(s) published to queue %q", published, broker.TaskQueue)
}

func buildMessages(count, bad, badRes int, file, res string) []message {
	var out []message
	for i := 0; i < count; i++ {
		f, r := file, res
		if f == "" {
			f = demoFiles[i%len(demoFiles)]
		}
		if r == "" {
			r = demoResolutions[i%len(demoResolutions)]
		}
		t := model.NewVideoTask(f, r)
		out = append(out, mustJSON(t, fmt.Sprintf("Filename=%q Res=%q", t.Filename, t.Resolution)))
	}
	for i := 0; i < badRes; i++ {
		t := model.NewVideoTask("retro.avi", "8K-ultra")
		out = append(out, mustJSON(t, fmt.Sprintf("Filename=%q Res=%q [unsupported resolution]", t.Filename, t.Resolution)))
	}
	for i := 0; i < bad; i++ {
		id := "bad-task-" + uuid.NewString()[:8]
		out = append(out, message{
			id:   id,
			body: []byte(`{"id":"` + id + `","filename":"broken.mp4","resolution":`), // обірваний JSON
			desc: "[malformed JSON payload]",
		})
	}
	return out
}

func mustJSON(t model.VideoTask, desc string) message {
	body, err := json.Marshal(t)
	if err != nil {
		log.Fatalf("[PRODUCER] marshal: %v", err)
	}
	return message{id: t.ID, body: body, desc: desc}
}
