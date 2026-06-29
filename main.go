package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	rand.Seed(time.Now().UnixNano())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	exitCode, err := run(ctx, os.Args[1:])
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
	}
	os.Exit(exitCode)
}

func run(ctx context.Context, args []string) (int, error) {
	if len(args) == 0 {
		return 1, usageError()
	}

	switch args[0] {
	case "coordinator":
		cli, err := parseCoordinatorCLI(args[1:])
		if err != nil {
			return 1, err
		}
		return runCoordinator(ctx, cli)
	case "agent":
		cli, err := parseAgentCLI(args[1:])
		if err != nil {
			return 1, err
		}
		return runAgent(ctx, cli)
	default:
		return 1, usageError()
	}
}

func usageError() error {
	return errors.New("usage: dcp coordinator [options] <source> <destination> <key-or-list>... | dcp agent [options] <coordinator-url> <password>")
}
