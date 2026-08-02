package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/Elia-Youssef/berth-demo/internal/verify"
)

const verifyUsage = "usage: berth verify [--scenario PATH] [--emit-baseline] [--print-fingerprint] [--engine fenced|naive]\n"

type verifyOptions struct {
	scenario         singlePathValue
	emitBaseline     bool
	printFingerprint bool
	engine           string
	help             bool
}

func runVerify(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	options, code := parseVerifyOptions(args, stdout, stderr)
	if code != exitOK || options.help {
		return code
	}
	path := verify.CanonicalScenarioPath
	if options.scenario.count == 1 {
		path = options.scenario.value
	}
	if options.emitBaseline && !isCanonicalScenarioPath(path) {
		_, _ = fmt.Fprintln(stderr, "--emit-baseline requires the canonical cleaned scenario path")
		return exitUsage
	}
	execution, err := runScenario(ctx, path)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%v\n", err)
		return exitRuntime
	}
	journalBytes, err := execution.shutdownAndMeasure()
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return exitRuntime
	}
	manifest, err := execution.run.BuildManifest(journalBytes)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "build baseline manifest: %v\n", err)
		return exitRuntime
	}
	if options.emitBaseline {
		encoded, marshalErr := verify.MarshalManifest(manifest)
		if marshalErr != nil {
			_, _ = fmt.Fprintf(stderr, "encode baseline manifest: %v\n", marshalErr)
			return exitRuntime
		}
		if writeErr := os.WriteFile(verify.BaselinePath, encoded, 0o644); writeErr != nil {
			_, _ = fmt.Fprintf(stderr, "write baseline manifest: %v\n", writeErr)
			return exitRuntime
		}
	} else {
		baseline, readErr := os.ReadFile(verify.BaselinePath)
		if readErr != nil {
			_, _ = fmt.Fprintf(stderr, "read baseline manifest: %v\n", readErr)
			return exitRuntime
		}
		if compareErr := verify.CompareManifest(manifest, baseline); compareErr != nil {
			_, _ = fmt.Fprintf(stderr, "verify baseline: %v\n", compareErr)
			return exitRuntime
		}
	}
	if options.engine == "naive" {
		controlErr := runNaiveVerification(ctx, path)
		var issue *verify.DoubleIssueError
		if !errors.As(controlErr, &issue) {
			if controlErr == nil {
				controlErr = errors.New("naive negative control unexpectedly succeeded")
			}
			_, _ = fmt.Fprintf(stderr, "verify naive control: %v\n", controlErr)
			return exitRuntime
		}
		_, _ = fmt.Fprintln(stderr, issue)
		return exitRuntime
	}
	if options.printFingerprint {
		_, _ = fmt.Fprintln(stdout, manifest.Final.Fingerprint)
		return exitOK
	}
	_, _ = fmt.Fprintf(stdout, "verified %s\n", manifest.Final.Fingerprint)
	return exitOK
}

func runNaiveVerification(ctx context.Context, path string) error {
	scenario, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return fmt.Errorf("read naive scenario: %w", err)
	}
	owned, err := openServeJournal("")
	if err != nil {
		return fmt.Errorf("open naive journal: %w", err)
	}
	controlErr := verify.RunNaiveControl(ctx, scenario, owned.file)
	if releaseErr := owned.release(); releaseErr != nil {
		return errors.Join(controlErr, fmt.Errorf("release naive journal: %w", releaseErr))
	}
	return controlErr
}

func isCanonicalScenarioPath(path string) bool {
	return filepath.Clean(path) == filepath.Clean(verify.CanonicalScenarioPath)
}

func parseVerifyOptions(args []string, stdout, stderr io.Writer) (verifyOptions, int) {
	options := verifyOptions{engine: "fenced"}
	flags := flag.NewFlagSet("verify", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Var(&options.scenario, "scenario", "scenario path")
	flags.BoolVar(&options.emitBaseline, "emit-baseline", false, "write the canonical baseline")
	flags.BoolVar(&options.printFingerprint, "print-fingerprint", false, "print only the observed fingerprint")
	flags.StringVar(&options.engine, "engine", options.engine, "engine implementation")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, verifyUsage)
			return verifyOptions{help: true}, exitOK
		}
		_, _ = fmt.Fprintln(stderr, err)
		_, _ = io.WriteString(stderr, verifyUsage)
		return verifyOptions{}, exitUsage
	}
	if flags.NArg() != 0 || options.scenario.count > 1 || options.scenario.count == 1 && options.scenario.value == "" {
		_, _ = io.WriteString(stderr, verifyUsage)
		return verifyOptions{}, exitUsage
	}
	switch options.engine {
	case "fenced":
	case "naive":
		if options.emitBaseline || options.printFingerprint {
			_, _ = fmt.Fprintln(stderr, "--engine naive cannot be combined with --emit-baseline or --print-fingerprint")
			return verifyOptions{}, exitUsage
		}
	default:
		_, _ = fmt.Fprintf(stderr, "unknown engine %q\n", options.engine)
		return verifyOptions{}, exitUsage
	}
	return options, exitOK
}
