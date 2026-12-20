package main

import (
	"context"
	"fmt"
	"log"

	"github.com/HaseethVardhan/go-task-queue/internal/config"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/redis"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	switch cfg.StorageBackend {
	case config.BackendPostgres:
		if cfg.DatabaseURL == "" {
			log.Fatal("DATABASE_URL is not set")
		}
		ctx, cancel := context.WithTimeout(context.Background(), cfg.DBConnectTimeout)
		defer cancel()

		db, err := postgres.OpenWithConfig(ctx, cfg.DatabaseURL, cfg.DBPoolConfig())
		if err != nil {
			log.Fatal(err)
		}
		defer db.Close()
		fmt.Println("Successfully connected to PostgreSQL!")

	case config.BackendRedis:
		rc := cfg.RedisConfig()
		ctx, cancel := context.WithTimeout(context.Background(), rc.DialTimeout)
		defer cancel()

		client, err := redis.Open(ctx, rc)
		if err != nil {
			log.Fatal(err)
		}
		defer client.Close()
		fmt.Println("Successfully connected to Redis!")

	default:
		log.Fatalf("unsupported storage backend %q", cfg.StorageBackend)
	}
}
