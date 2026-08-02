package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/api"
	"github.com/Elia-Youssef/berth-demo/internal/verify"
)

const verifyUsage = "usage: berth verify [--scenario PATH] [--emit-baseline] [--print-fingerprint] [--engine fenced|naive] [--present [--port PORT] [--open]]\n"

type verifyOptions struct {
	scenario         singlePathValue
	emitBaseline     bool
	printFingerprint bool
	engine           string
	present          bool
	port             singlePortValue
	open             bool
	help             bool
}

type singlePortValue struct {
	value int
	count int
}

func (v *singlePortValue) String() string {
	return strconv.Itoa(v.value)
}

func (v *singlePortValue) Set(value string) error {
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return err
	}
	v.value = parsed
	v.count++
	return nil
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
		if options.present {
			return runNaivePresentation(ctx, path, options.port.value, options.open, stdout, stderr)
		}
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

func runNaivePresentation(ctx context.Context, path string, port int, open bool, stdout, stderr io.Writer) int {
	scenario, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "read naive scenario: %v\n", err)
		return exitRuntime
	}
	owned, err := openServeJournal("")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "open naive journal: %v\n", err)
		return exitRuntime
	}
	evidence, err := verify.PrepareNaiveControl(ctx, scenario, owned.file)
	if err != nil {
		return finishServe(nil, nil, nil, owned, fmt.Errorf("prepare naive control: %w", err), stderr, httpShutdownGracePeriod)
	}
	history := &api.HistoryDivergence{
		Version:  evidence.Version,
		Sequence: evidence.Issue.Seq,
		Capacity: evidence.Issue.Capacity,
		Issued:   evidence.Issue.Issued,
	}
	decoder, err := api.NewDecoderFromState(8, evidence.Engine.Snapshot())
	if err != nil {
		return finishServe(nil, nil, evidence.Engine, owned, fmt.Errorf("initialize naive evidence decoder: %w", err), stderr, httpShutdownGracePeriod)
	}
	handler, err := api.NewHandler(api.HandlerConfig{
		Engine: evidence.Engine, Decoder: decoder, HistoryDivergence: history,
	})
	if err != nil {
		return finishServe(nil, nil, evidence.Engine, owned, fmt.Errorf("initialize naive evidence API: %w", err), stderr, httpShutdownGracePeriod)
	}
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return finishServe(handler, nil, evidence.Engine, owned, fmt.Errorf("listen on loopback: %w", err), stderr, httpShutdownGracePeriod)
	}
	startupURL := naivePresentationURL(listener.Addr().(*net.TCPAddr).Port)
	server := &http.Server{Handler: serveHandler(handler, false), ReadHeaderTimeout: 5 * time.Second}
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- server.Serve(listener) }()
	if _, err := fmt.Fprintln(stdout, startupURL); err != nil {
		return finishServe(handler, server, evidence.Engine, owned, fmt.Errorf("write startup URL: %w", err), stderr, httpShutdownGracePeriod, serveErrors)
	}
	if open {
		if err := openBrowser(startupURL); err != nil {
			return finishServe(handler, server, evidence.Engine, owned, fmt.Errorf("open operations console: %w", err), stderr, httpShutdownGracePeriod, serveErrors)
		}
	}
	var runtimeErr error
	select {
	case <-ctx.Done():
	case err := <-serveErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			runtimeErr = err
		}
		serveErrors = nil
	}
	return finishServe(handler, server, evidence.Engine, owned, runtimeErr, stderr, httpShutdownGracePeriod, serveErrors)
}

func naivePresentationURL(port int) string {
	return fmt.Sprintf("http://127.0.0.1:%d/?present=1&autoplay=0", port)
}

func isCanonicalScenarioPath(path string) bool {
	return filepath.Clean(path) == filepath.Clean(verify.CanonicalScenarioPath)
}

func parseVerifyOptions(args []string, stdout, stderr io.Writer) (verifyOptions, int) {
	options := verifyOptions{engine: "fenced", port: singlePortValue{value: 8080}}
	flags := flag.NewFlagSet("verify", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Var(&options.scenario, "scenario", "scenario path")
	flags.BoolVar(&options.emitBaseline, "emit-baseline", false, "write the canonical baseline")
	flags.BoolVar(&options.printFingerprint, "print-fingerprint", false, "print only the observed fingerprint")
	flags.StringVar(&options.engine, "engine", options.engine, "engine implementation")
	flags.BoolVar(&options.present, "present", false, "serve the read-only naive evidence console")
	flags.Var(&options.port, "port", "loopback TCP port for naive presentation")
	flags.BoolVar(&options.open, "open", false, "open the naive evidence console")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, verifyUsage)
			return verifyOptions{help: true}, exitOK
		}
		_, _ = fmt.Fprintln(stderr, err)
		_, _ = io.WriteString(stderr, verifyUsage)
		return verifyOptions{}, exitUsage
	}
	if flags.NArg() != 0 || options.scenario.count > 1 || options.scenario.count == 1 && options.scenario.value == "" ||
		options.port.count > 1 || options.port.value < 0 || options.port.value > 65535 {
		_, _ = io.WriteString(stderr, verifyUsage)
		return verifyOptions{}, exitUsage
	}
	switch options.engine {
	case "fenced":
		if options.present || options.port.count != 0 || options.open {
			_, _ = fmt.Fprintln(stderr, "--present, --port, and --open require --engine naive --present")
			return verifyOptions{}, exitUsage
		}
	case "naive":
		if options.emitBaseline || options.printFingerprint {
			_, _ = fmt.Fprintln(stderr, "--engine naive cannot be combined with --emit-baseline or --print-fingerprint")
			return verifyOptions{}, exitUsage
		}
		if !options.present && (options.port.count != 0 || options.open) {
			_, _ = fmt.Fprintln(stderr, "--port and --open require --engine naive --present")
			return verifyOptions{}, exitUsage
		}
	default:
		_, _ = fmt.Fprintf(stderr, "unknown engine %q\n", options.engine)
		return verifyOptions{}, exitUsage
	}
	return options, exitOK
}
