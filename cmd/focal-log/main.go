// focal-log tails the log files listed in focal-log.yaml plus every running
// Docker container, stitches multiline records, clusters them with a
// simplified Drain algorithm, persists them to SQLite and serves a dashboard
// of the resulting clusters.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/shivam-sbh/focal-log/internal/config"
	"github.com/shivam-sbh/focal-log/internal/pipeline"
	"github.com/shivam-sbh/focal-log/internal/server"
	"github.com/shivam-sbh/focal-log/internal/source/docker"
	"github.com/shivam-sbh/focal-log/internal/store"
	"github.com/shivam-sbh/focal-log/internal/tail"
)

func main() {
	configPath := flag.String("config", "focal-log.yaml", "path to config file")
	dbPath := flag.String("db", "focal-log.db", "path to SQLite database")
	httpAddr := flag.String("http", "127.0.0.1:9700", "dashboard listen address (empty to disable)")
	noDocker := flag.Bool("no-docker", false, "skip Docker container discovery")
	quiet := flag.Bool("quiet", false, "don't print cluster updates to stdout")
	threshold := flag.Float64("threshold", 0.7, "Drain cluster similarity threshold (0-1)")
	bufferSize := flag.Int("buffer-size", 10000, "per-source ring buffer capacity (records)")
	idleFlush := flag.Duration("idle-flush", 500*time.Millisecond, "max time to hold a record waiting for continuation lines")
	flag.Parse()

	err := run(*configPath, *dbPath, *httpAddr, *noDocker, *quiet, pipeline.Options{
		Threshold:  *threshold,
		BufferSize: *bufferSize,
		IdleFlush:  *idleFlush,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "focal-log: %v\n", err)
		os.Exit(1)
	}
}

func run(configPath, dbPath, httpAddr string, noDocker, quiet bool, opts pipeline.Options) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}

	db, err := store.Open(dbPath)
	if err != nil {
		return err
	}
	defer db.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	stats := server.NewStats()
	if httpAddr != "" {
		srv, err := serve(httpAddr, db, stats)
		if err != nil {
			return err
		}
		defer srv.Close()
	}

	updates := make(chan pipeline.Update)
	var wg sync.WaitGroup

	start := func(name string, lines <-chan string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pipeline.New(name, opts).Run(ctx, lines, updates)
		}()
	}

	for _, svc := range cfg.Services {
		lines := make(chan string)
		go func(svc config.Service) {
			if err := tail.Follow(ctx, svc.Path, lines); err != nil {
				fmt.Fprintf(os.Stderr, "focal-log: %v\n", err)
			}
		}(svc)
		start(svc.Name, lines)
		fmt.Printf("focal-log: tailing %s (%s)\n", svc.Name, svc.Path)
	}

	if !noDocker {
		wg.Add(1)
		go func() {
			defer wg.Done()
			watchDocker(ctx, start)
		}()
	}

	go func() {
		wg.Wait()
		close(updates)
	}()

	for u := range updates {
		err := db.Write(store.Cluster{
			Source:    u.Source,
			ClusterID: u.ClusterID,
			Template:  u.Template,
			Count:     u.Count,
			First:     u.First,
			Last:      u.Last,
		}, u.Record, u.Last)
		if err != nil {
			fmt.Fprintf(os.Stderr, "focal-log: %v\n", err)
		}
		stats.Set(u.Source, u.Dropped)
		if !quiet {
			fmt.Printf("[%s cluster %d] count=%d dropped=%d | %s\n",
				u.Source, u.ClusterID, u.Count, u.Dropped, u.Template)
		}
	}
	return nil
}

// serve starts the dashboard. The listener is opened synchronously so a busy
// port fails the daemon outright instead of leaving it running headless.
func serve(addr string, db *store.Store, stats *server.Stats) (*http.Server, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dashboard: %w", err)
	}
	srv := &http.Server{Handler: server.New(db, stats)}
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "focal-log: dashboard: %v\n", err)
		}
	}()
	fmt.Printf("focal-log: dashboard on http://%s\n", listener.Addr())
	return srv, nil
}

// watchDocker attaches a pipeline to every running container and to any
// container started later. Docker being unavailable is not fatal: file
// sources keep working.
func watchDocker(ctx context.Context, start func(string, <-chan string)) {
	client := docker.New()
	if err := client.Ping(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "focal-log: docker unavailable, continuing with file sources only")
		return
	}

	sources := make(chan docker.Source)
	go func() {
		if err := client.Watch(ctx, sources); err != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "focal-log: %v\n", err)
		}
	}()

	for src := range sources {
		start(src.Name, src.Lines)
		fmt.Printf("focal-log: attached to container %s\n", src.Name)
	}
}
