// edge-router is an explicit ALPN front door. --check-config validates only;
// serving requires an explicitly opened listener and never dials during checks.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"unicode"

	"crawler-platform/contracts/gateway/edge"
)

var notifyContext = signal.NotifyContext

type routerRunner interface {
	Serve(context.Context, net.Listener) error
}

var newRouter = func(cfg edge.Config) (routerRunner, error) { return edge.New(cfg) }

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("edge-router", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "absolute private JSON configuration")
	check := flags.Bool("check-config", false, "validate configuration only; no bind or dial")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *configPath == "" {
		fmt.Fprintln(stderr, "EDGE_CONFIG_REQUIRED")
		return 2
	}
	cfg, err := edge.Load(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, stable(err))
		return 2
	}
	if *check {
		fmt.Fprintln(stdout, "EDGE_CONFIG_OK")
		return 0
	}
	listener, err := net.Listen("tcp", cfg.ListenAddress)
	if err != nil {
		fmt.Fprintln(stderr, "EDGE_LISTEN_FAILED")
		return 1
	}
	defer listener.Close()
	router, err := newRouter(cfg)
	if err != nil {
		fmt.Fprintln(stderr, stable(err))
		return 1
	}
	fmt.Fprintln(stdout, "EDGE_ROUTER_READY")
	ctx, stop := notifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err = router.Serve(ctx, listener); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, stable(err))
		return 1
	}
	return 0
}

func stable(err error) string {
	code := err.Error()
	if len(code) > 96 || !safeCode(code) {
		return "EDGE_INTERNAL_ERROR"
	}
	return code
}

func safeCode(value string) bool {
	for _, r := range value {
		if r != '_' && !unicode.IsUpper(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return strings.HasPrefix(value, "EDGE_")
}
