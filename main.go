package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const count = 10000
const value = "Hello from Go benchmark!"

func main() {
	ctx := context.Background()

	pg, err := pgxpool.New(ctx, "postgres://test:test@127.0.0.1:5433/benchmark?sslmode=disable")
	if err != nil {
		log.Fatal(err)
	}
	defer pg.Close()

	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}
	_, err = pg.Exec(ctx, "CREATE TABLE IF NOT EXISTS benchmark (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
	if err != nil {
		log.Fatal(err)
	}
	_, err = pg.Exec(ctx, "TRUNCATE TABLE benchmark")
	if err != nil {
		log.Fatal(err)
	}

	pgWrite := writePostgres(ctx, pg)
	redisWrite := writeRedis(ctx, rdb)
	pgRead := readPostgres(ctx, pg)
	redisRead := readRedis(ctx, rdb)

	fmt.Println()
	fmt.Println("WRITE RESULTS")
	printResult("PostgreSQL", pgWrite)
	printResult("Redis", redisWrite)

	fmt.Println()
	fmt.Println("READ RESULTS")
	printResult("PostgreSQL", pgRead)
	printResult("Redis", redisRead)
}

func writePostgres(ctx context.Context, pg *pgxpool.Pool) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key:%d", i)
		_, err := pg.Exec(ctx, "INSERT INTO benchmark(key, value) VALUES ($1, $2)", key, value)
		if err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func writeRedis(ctx context.Context, rdb *redis.Client) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key:%d", i)
		if err := rdb.Set(ctx, key, value, 0).Err(); err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func readPostgres(ctx context.Context, pg *pgxpool.Pool) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key:%d", i)
		var result string
		err := pg.QueryRow(ctx, "SELECT value FROM benchmark WHERE key = $1", key).Scan(&result)
		if err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func readRedis(ctx context.Context, rdb *redis.Client) time.Duration {
	start := time.Now()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key:%d", i)
		if err := rdb.Get(ctx, key).Err(); err != nil {
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func printResult(name string, d time.Duration) {
	ms := d.Seconds() * 1000
	ops := float64(count) / d.Seconds()
	fmt.Printf("%-12s %8.2f ms   %10.0f ops/sec\n", name, ms, ops)
}
