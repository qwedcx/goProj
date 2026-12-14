package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

const count = 10000
const value = "Hello from Go benchmark!"
const kafkaAddr = "kafka:9092"

type Metric struct {
	DB        string  `json:"db"`
	Operation string  `json:"operation"`
	Duration  float64 `json:"duration_ms"`
	Ops       float64 `json:"ops_per_sec"`
}

func main() {
	ctx := context.Background()
	waitKafka(kafkaAddr)

	pg, err := pgxpool.New(ctx, "postgres://test:test@postgres:5432/benchmark?sslmode=disable")
	if err != nil {
		log.Fatal(err)
	}
	defer pg.Close()

	rdb := redis.NewClient(&redis.Options{Addr: "redis:6379"})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}

	pg.Exec(ctx, "CREATE TABLE IF NOT EXISTS benchmark (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
	pg.Exec(ctx, "TRUNCATE TABLE benchmark")
	pg.Exec(ctx, `CREATE TABLE IF NOT EXISTS metrics (id SERIAL PRIMARY KEY, db_name TEXT, operation TEXT, duration_ms DOUBLE PRECISION, ops_per_sec DOUBLE PRECISION, created_at TIMESTAMP DEFAULT NOW())`)

	fmt.Println("Connected!")

	metrics := []Metric{
		{"PostgreSQL", "write", ms(writePostgres(ctx, pg)), 0},
		{"Redis", "write", ms(writeRedis(ctx, rdb)), 0},
		{"PostgreSQL", "read", ms(readPostgres(ctx, pg)), 0},
		{"Redis", "read", ms(readRedis(ctx, rdb)), 0},
	}
	for i := range metrics {
		metrics[i].Ops = float64(count) / (metrics[i].Duration / 1000)
	}

	fmt.Println("RESULTS")
	for _, m := range metrics {
		fmt.Printf("%-12s %-6s %8.2f ms   %10.0f ops/sec\n", m.DB, m.Operation, m.Duration, m.Ops)
	}

	topic := fmt.Sprintf("metrics-%d", time.Now().UnixNano())
	writer := &kafka.Writer{Addr: kafka.TCP(kafkaAddr), Topic: topic, Balancer: &kafka.LeastBytes{}, RequiredAcks: kafka.RequireAll}
	defer writer.Close()
	for _, m := range metrics {
		data, _ := json.Marshal(m)
		if err := writer.WriteMessages(ctx, kafka.Message{Value: data}); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Println("Metrics sent to Kafka:", topic)

	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{kafkaAddr}, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 10e6})
	defer reader.Close()
	reader.SetOffset(kafka.FirstOffset)
	rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for i := 0; i < len(metrics); i++ {
		msg, err := reader.ReadMessage(rctx)
		if err != nil {
			log.Fatal(err)
		}
		var m Metric
		json.Unmarshal(msg.Value, &m)
		if _, err := pg.Exec(ctx, "INSERT INTO metrics (db_name, operation, duration_ms, ops_per_sec) VALUES ($1, $2, $3, $4)", m.DB, m.Operation, m.Duration, m.Ops); err != nil {
			log.Fatal(err)
		}
		rdb.HSet(ctx, "benchmark:metrics", m.DB+":"+m.Operation+":duration_ms", m.Duration)
		rdb.HSet(ctx, "benchmark:metrics", m.DB+":"+m.Operation+":ops_per_sec", m.Ops)
		fmt.Printf("Processed: %s %s\n", m.DB, m.Operation)
	}
	fmt.Println("Done.")
}

func waitKafka(addr string) {
	for i := 0; i < 30; i++ {
		c, err := kafka.Dial("tcp", addr)
		if err == nil {
			c.Close()
			return
		}
		time.Sleep(time.Second)
	}
	log.Fatal("kafka not ready")
}

func ms(d time.Duration) float64 { return d.Seconds() * 1000 }

func writePostgres(ctx context.Context, pg *pgxpool.Pool) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key:%d", i)
		if _, err := pg.Exec(ctx, "INSERT INTO benchmark(key, value) VALUES ($1, $2)", key, value); err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func writeRedis(ctx context.Context, rdb *redis.Client) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		if err := rdb.Set(ctx, fmt.Sprintf("key:%d", i), value, 0).Err(); err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func readPostgres(ctx context.Context, pg *pgxpool.Pool) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		var r string
		if err := pg.QueryRow(ctx, "SELECT value FROM benchmark WHERE key = $1", fmt.Sprintf("key:%d", i)).Scan(&r); err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func readRedis(ctx context.Context, rdb *redis.Client) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		if err := rdb.Get(ctx, fmt.Sprintf("key:%d", i)).Err(); err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}
