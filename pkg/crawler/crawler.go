package crawler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

// Config controls crawler behavior.
type Config struct {
	Domain     string
	Workers    int
	RatePerSec int
	Depth      int
}

// Crawler holds state.
type Crawler struct {
	cfg     Config
	client  *http.Client
	db      *sql.DB
	visited map[string]int // url -> depth visited
	mu      sync.Mutex
	lim     <-chan time.Time // rate limiter ticker channel
}

// New creates a crawler.
func New(cfg Config, db *sql.DB) *Crawler {
	var tick <-chan time.Time
	if cfg.RatePerSec > 0 {
		interval := time.Second / time.Duration(cfg.RatePerSec)
		t := time.NewTicker(interval)
		// drain initial tick immediately so clients don't have to wait
		<-t.C
		tick = t.C
	}

	return &Crawler{
		cfg:     cfg,
		client:  &http.Client{Timeout: 15 * time.Second},
		db:      db,
		visited: make(map[string]int),
		lim:     tick,
	}
}

// Run starts crawling from startURL.
func (c *Crawler) Run(ctx context.Context, startURL string) error {
	jobs := make(chan job)
	wg := sync.WaitGroup{}

	// worker pool
	for i := 0; i < c.cfg.Workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range jobs {
				if err := c.process(ctx, j); err != nil {
					log.Printf("worker %d: process %s: %v", id, j.url, err)
				}
			}
		}(i)
	}

	// seed
	c.enqueue(startURL, 0, jobs)

	// wait for workers to finish: close jobs when no more to enqueue
	// We'll use a simple approach: breadth-first by depth.
	// Create a queue for each depth level up to cfg.Depth.

	for d := 0; d <= c.cfg.Depth; d++ {
		// collect urls at depth d
		urls := c.urlsAtDepth(d)
		if len(urls) == 0 {
			continue
		}
		// enqueue them (workers already running)
		for _, u := range urls {
			c.enqueue(u, d, jobs)
		}
		// small sleep to allow rate limiter to regulate requests
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return ctx.Err()
		default:
		}
	}

	// finished enqueuing
	close(jobs)
	wg.Wait()
	return nil
}

func (c *Crawler) enqueue(u string, depth int, jobs chan<- job) {
	c.mu.Lock()
	// only enqueue if not visited OR found with a greater depth (we want shallowest)
	prev, ok := c.visited[u]
	if ok && prev <= depth {
		c.mu.Unlock()
		return
	}
	c.visited[u] = depth
	c.mu.Unlock()

	jobs <- job{url: u, depth: depth}
}

func (c *Crawler) urlsAtDepth(d int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0)
	for u, dep := range c.visited {
		if dep == d {
			out = append(out, u)
		}
	}
	return out
}

type job struct {
	url   string
	depth int
}

// process fetches page, parses metadata, stores it, and discovers links.
func (c *Crawler) process(ctx context.Context, j job) error {
	// rate limit
	if c.lim != nil {
		select {
		case <-c.lim:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	req, err := http.NewRequestWithContext(ctx, "GET", j.url, nil)
	if err != nil {
		return err
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("non-200: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	title := extractTitle(string(body))
	words := countWords(string(body))

	// store metadata
	if err := savePage(c.db, j.url, title, words); err != nil {
		log.Printf("save page: %v", err)
	}

	// if we are at max depth, do not parse links
	if j.depth >= c.cfg.Depth {
		return nil
	}

	links, err := parseLinks(string(body), j.url)
	if err != nil {
		return err
	}

	// enqueue new links (only same domain)
	for _, l := range links {
		u, err := url.Parse(l)
		if err != nil {
			continue
		}
		if u.Host == "" {
			// relative URL: resolve
			base, _ := url.Parse(j.url)
			u = base.ResolveReference(u)
		}
		if u.Host != c.cfg.Domain {
			continue
		}
		// add to visited map with depth+1
		c.mu.Lock()
		if prev, ok := c.visited[u.String()]; !ok || prev > j.depth+1 {
			c.visited[u.String()] = j.depth + 1
		}
		c.mu.Unlock()
	}

	return nil
}

func extractTitle(htmlStr string) string {
	r := strings.NewReader(htmlStr)
	n := html.NewTokenizer(r)
	for {
		t := n.Next()
		switch t {
		case html.ErrorToken:
			return ""
		case html.StartTagToken:
			tok := n.Token()
			if tok.Data == "title" {
				n.Next()
				return strings.TrimSpace(html.UnescapeString(string(n.Text())))
			}
		}
	}
}

func countWords(s string) int {
	// a very simple word count
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	fields := strings.Fields(s)
	return len(fields)
}

func parseLinks(body, baseURL string) ([]string, error) {
	r := strings.NewReader(body)
	z := html.NewTokenizer(r)
	var links []string
	for {
		t := z.Next()
		switch t {
		case html.ErrorToken:
			if z.Err() == io.EOF {
				return links, nil
			}
			return links, z.Err()
		case html.StartTagToken:
			tok := z.Token()
			if tok.Data == "a" {
				for _, attr := range tok.Attr {
					if attr.Key == "href" {
						href := strings.TrimSpace(attr.Val)
						if href != "" && !strings.HasPrefix(href, "mailto:") && !strings.HasPrefix(href, "javascript:") {
							links = append(links, href)
						}
					}
				}
			}
		}
	}
}

func savePage(db *sql.DB, url, title string, words int) error {
	if db == nil {
		return errors.New("db nil")
	}
	stmt := `INSERT INTO pages (url, title, word_count, crawled_at) VALUES (?, ?, ?, datetime('now'))`
	_, err := db.Exec(stmt, url, title, words)
	return err
}
