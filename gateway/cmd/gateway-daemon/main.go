package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	"crawler-platform/contracts/gateway/daemon"
)

var openRuntime = daemon.OpenRuntime

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("gateway-daemon", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "absolute path to gateway daemon JSON configuration")
	check := flags.Bool("check-config", false, "validate configuration and files without connecting")
	if err := flags.Parse(args); err != nil || *configPath == "" {
		fmt.Fprintln(stderr, "gateway-daemon: GATEWAY_DAEMON_CONFIG_REQUIRED")
		return 2
	}
	if *check {
		plan, err := daemon.CheckConfiguration(*configPath)
		if err != nil {
			fmt.Fprintf(stderr, "gateway-daemon: %s\n", daemon.ErrorCode(err))
			return 1
		}
		fmt.Fprintf(stdout, "GATEWAY_DAEMON_CONFIG_OK listen=%s trust_domain=%s stream=%s consumer_group=%s\n",
			plan.ListenAddress, plan.TrustDomain, plan.StreamName, plan.ConsumerGroup)
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger := log.New(stderr, "gateway-daemon ", log.LstdFlags|log.LUTC|log.Lmicroseconds)
	runtime, err := openRuntime(ctx, *configPath, nil, func(format string, values ...any) {
		logger.Printf(format, values...)
	})
	if err != nil {
		fmt.Fprintf(stderr, "gateway-daemon: %s\n", daemon.ErrorCode(err))
		return 1
	}
	defer runtime.Close()
	if err := runtime.Start(ctx); err != nil {
		fmt.Fprintf(stderr, "gateway-daemon: %s\n", daemon.ErrorCode(err))
		return 1
	}
	fmt.Fprintf(stdout, "GATEWAY_DAEMON_READY listen=%s\n", runtime.Address())
	exitCode := 0
	if err := runtime.Wait(ctx); err != nil {
		fmt.Fprintf(stderr, "gateway-daemon: %s\n", daemon.ErrorCode(err))
		exitCode = 1
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), runtime.ShutdownTimeout())
	defer cancel()
	if err := runtime.Shutdown(shutdownCtx); err != nil {
		fmt.Fprintf(stderr, "gateway-daemon: %s\n", daemon.ErrorCode(err))
		return 1
	}
	return exitCode
}
