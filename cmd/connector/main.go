package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/internal/config"
	"personal-agent/platform/internal/hermes"
	"syscall"
)

func run(ctx context.Context, path string) error {
	var cfg config.Connector
	if err := config.Read(path, &cfg); err != nil {
		return err
	}
	tls, err := cfg.TLS.Config(false)
	if err != nil {
		return err
	}
	var b agent.Backend
	if cfg.Echo {
		if !config.Local(cfg.Address) {
			return errors.New("echo requires loopback")
		}
		b = agent.Echo{Account: cfg.Account}
	} else {
		h, err := hermes.New(cfg.Account, cfg.Local)
		if err != nil {
			return err
		}
		defer h.Close()
		b = h
	}
	connector := agent.Connector{Instance: cfg.Instance, Account: cfg.Account, Address: cfg.Address, TLS: tls, Backend: b}
	return connector.Run(ctx)
}
func main() {
	f := flag.String("config", "connector.json", "cloud computer configuration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *f); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
