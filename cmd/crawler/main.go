package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"time"

	"concurrent-crawler/pkg/crawler"
	"concurrent-crawler/pkg/storage"
	_ "modernc.org/sqlite"
)

func main() {
	start := flag.String("start", "https://golang.org", "start URL")
	workers := flag.Int("workers", 2, "number of worker goroutines")
	rate := flag.Int("rate", 5, "requests per second")
	dbpath := flag.String("db", "crawler.db", "sqlite db path (created)")
	depth := flag.Int("depth", 0, "crawl depth (0 = only start)")
	flag.Parse()

	u, err := url.Parse(*start)
	if err != nil {
		log.Fatalf("invalid start url: %v", err)
	}

	// open DB
	db, err := sql.Open("sqlite", *dbpath)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	if err := storage.InitDB(db); err != nil {
		log.Fatalf("init db: %v", err)
	}

	cfg := crawler.Config{
		Domain:     u.Host,
		Workers:    *workers,
		RatePerSec: *rate,
		Depth:      *depth,
	}

	c := crawler.New(cfg, db)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	if err := c.Run(ctx, u.String()); err != nil {
		log.Printf("crawler finished with error: %v", err)
	}

	fmt.Println("Done. DB:", *dbpath)
	os.Exit(0)
}
