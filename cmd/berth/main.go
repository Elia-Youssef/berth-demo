package main

import (
	"fmt"
	"io"
	"os"
)

const (
	exitOK             = 0
	exitUsage          = 2
	exitNotImplemented = 3
)

const usage = "usage: berth <demo|serve|replay|verify> [options]\n"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = io.WriteString(stderr, usage)
		return exitUsage
	}

	switch args[0] {
	case "-h", "--help", "help":
		_, _ = io.WriteString(stdout, usage)
		return exitOK
	case "demo", "serve", "replay", "verify":
		_, _ = fmt.Fprintf(stderr, "berth %s is not implemented yet\n", args[0])
		return exitNotImplemented
	default:
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		_, _ = io.WriteString(stderr, usage)
		return exitUsage
	}
}
