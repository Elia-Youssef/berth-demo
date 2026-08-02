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
  demo     run the canonical demonstration (available in a later phase)
  serve    serve the fenced HTTP API on loopback
  replay   verify and replay a journal offline
  verify   reproduce the canonical baseline (available in a later phase)
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), shutdownSignals()...)
	defer stop()
	os.Exit(runContext(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	return runContext(context.Background(), args, stdout, stderr)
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
		return runReplay(args[1:], stdout, stderr)
	case "demo", "verify":
		return runUnavailable(args[0], args[1:], stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		_, _ = io.WriteString(stderr, usage)
		return exitUsage
	}
}

func runUnavailable(command string, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		_, _ = fmt.Fprintf(stdout, "usage: berth %s [options]\n", command)
		return exitOK
	}
	_, _ = fmt.Fprintf(stderr, "berth %s is a recognized feature that is unavailable in this phase\n", command)
	return exitFeatureUnavailable
}
