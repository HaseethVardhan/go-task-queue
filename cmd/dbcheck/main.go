package main

import (
	"context"
	"fmt"
	"log"

	"github.com/HaseethVardhan/go-task-queue/internal/config"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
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
}
