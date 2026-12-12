package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"llm-fanout-proxy/internal/gateway"
)

type usageError struct{ error }

func main() {
	if err := run(); err != nil {
		log.Print(err)
		if _, invalid := err.(usageError); invalid {
			os.Exit(2)
		}
		os.Exit(1)
	}
}
func run() error {
	path := flag.String("config", "", "YAML configuration file")
	listen := flag.String("listen", "", "override the loopback listen address")
	externalOnly := flag.Bool("external-only", false, "serve only configured external providers")
	nativeOnly := flag.Bool("native-only", false, "serve only the ChatGPT backend using the caller's own credentials")
	var providers *string
	flag.Func("providers", "serve only the comma-separated provider names (use openai for native ChatGPT)", func(value string) error {
		providers = &value
		return nil
	})
	check := flag.Bool("check", false, "validate configuration and required environment variables, then exit")
	flag.Parse()
	if *path == "" {
		return fmt.Errorf("-config is required")
	}
	if providers != nil && (*nativeOnly || *externalOnly) {
		return usageError{fmt.Errorf("-providers cannot be combined with -native-only or -external-only")}
	}
	if *nativeOnly && *externalOnly {
		return fmt.Errorf("-native-only and -external-only cannot be combined")
	}
	load := gateway.Load
	if *nativeOnly {
		load = gateway.LoadNative
	}
	cfg, err := load(*path)
	if err != nil {
		return err
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	cfg.ExternalOnly = *externalOnly
	if providers != nil {
		if err := cfg.SelectProviders(*providers); err != nil {
			return usageError{err}
		}
	}
	handler, err := gateway.New(cfg)
	if err != nil {
		return err
	}
	defer handler.Close()
	if *check {
		if err := handler.CheckProviderKeys(); err != nil {
			return err
		}
		fmt.Println("configuration valid")
		return nil
	}
	server := &http.Server{Addr: cfg.Listen, Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 1 << 20}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	log.Printf("listening on %s", cfg.Listen)
	select {
	case err := <-done:
		if err != http.ErrServerClosed {
			return err
		}
		return nil
	case <-ctx.Done():
	}
	_ = handler.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		return err
	}
	return nil
}
