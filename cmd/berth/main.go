package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
)

const (
	exitOK                 = 0
	exitRuntime            = 1
	exitUsage              = 2
	exitFeatureUnavailable = 3
)

const usage = `usage: berth <demo|serve|replay|verify> [options]

commands:
  demo     run and serve the canonical demonstration
  serve    serve the fenced HTTP API and operations console on loopback
  replay   verify and replay a journal offline
  verify   reproduce the canonical baseline
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), shutdownSignals()...)
	defer stop()
	os.Exit(runContext(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func runContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if ctx == nil || stdout == nil || stderr == nil {
		return exitRuntime
	}
	if len(args) == 0 {
		_, _ = io.WriteString(stderr, usage)
		return exitUsage
	}

	switch args[0] {
	case "-h", "--help", "help":
		if len(args) != 1 {
			_, _ = fmt.Fprintln(stderr, "help does not accept arguments")
			_, _ = io.WriteString(stderr, usage)
			return exitUsage
		}
		_, _ = io.WriteString(stdout, usage)
		return exitOK
	case "serve":
		return runServe(ctx, args[1:], stdout, stderr)
	case "replay":
		return runReplay(ctx, args[1:], stdout, stderr)
	case "demo":
		return runDemo(ctx, args[1:], stdout, stderr)
	case "verify":
		return runVerify(ctx, args[1:], stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		_, _ = io.WriteString(stderr, usage)
		return exitUsage
	}
}
