// Command gm-runner holds one Google Messages session for one comms.broker account.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/comms-broker/gm-runner/internal/app"
	"github.com/comms-broker/gm-runner/internal/buildinfo"
	"github.com/comms-broker/gm-runner/internal/config"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "healthcheck" {
		return healthcheck(stderr)
	}
	flags := flag.NewFlagSet("gm-runner", flag.ContinueOnError)
	flags.SetOutput(stderr)
	version := flags.Bool("version", false, "print the version, commit, licence and source URL and exit")
	flags.Usage = func() {
		fmt.Fprintf(stderr, "usage: gm-runner [-version] | gm-runner healthcheck\n\nenvironment:\n%s", config.Usage())
	}
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *version {
		info := buildinfo.Read()
		fmt.Fprintf(stdout, "gm-runner %s\ncommit %s\nlibgm %s\nlicence %s\nsource %s\n", info.Version, info.Revision, info.ProtocolVersion, rpc.License, info.SourceURL)
		return 0
	}
	cfg, err := config.FromEnv(os.LookupEnv)
	if err != nil {
		fmt.Fprintf(stderr, "gm-runner: %v\n", err)
		return 2
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-signals
		cancel()
		<-signals
		os.Exit(1)
	}()
	if err := app.Run(ctx, cfg, stdout); err != nil {
		fmt.Fprintf(stderr, "gm-runner: %v\n", err)
		return 1
	}
	return 0
}

func healthcheck(stderr io.Writer) int {
	addr := os.Getenv("CB_HEALTH_ADDR")
	if addr == "" {
		addr = config.DefaultHealthAddr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		fmt.Fprintf(stderr, "healthcheck: CB_HEALTH_ADDR: %v\n", err)
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/healthz", nil) //nolint:gosec // G704: the operator's own health address
	if err != nil {
		fmt.Fprintf(stderr, "healthcheck: %v\n", err)
		return 1
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // G704: the operator's own health address
	if err != nil {
		fmt.Fprintf(stderr, "healthcheck: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(stderr, "healthcheck: /healthz answered %d\n", resp.StatusCode)
		return 1
	}
	return 0
}
