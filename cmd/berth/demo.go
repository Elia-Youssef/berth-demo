package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/api"
	"github.com/Elia-Youssef/berth-demo/internal/verify"
)

const demoUsage = "usage: berth demo [--port PORT] [--open] [--no-autoplay]\n"

type demoOptions struct {
	port       int
	open       bool
	noAutoplay bool
	help       bool
}

func runDemo(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runDemoWithGracePeriodAndOpener(ctx, args, stdout, stderr, httpShutdownGracePeriod, openBrowser)
}

func runDemoWithGracePeriodAndOpener(ctx context.Context, args []string, stdout, stderr io.Writer, gracePeriod time.Duration, opener browserOpener) int {
	options, code := parseDemoOptions(args, stdout, stderr)
	if code != exitOK || options.help {
		return code
	}
	if ctx.Err() != nil {
		return exitOK
	}
	execution, err := runScenario(ctx, verify.CanonicalScenarioPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return exitRuntime
	}
	apiHandler, err := api.NewHandler(api.HandlerConfig{Engine: execution.run.Engine, Decoder: execution.run.Decoder})
	if err != nil {
		return finishServe(nil, nil, execution.run.Engine, execution.journal, err, stderr, gracePeriod)
	}
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(options.port)))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "listen on loopback: %v\n", err)
		return finishServe(apiHandler, nil, execution.run.Engine, execution.journal, err, stderr, gracePeriod)
	}
	if err := json.NewEncoder(stdout).Encode(execution.run.Summary); err != nil {
		_, _ = fmt.Fprintf(stderr, "write demo summary: %v\n", err)
		_ = listener.Close()
		return finishServe(apiHandler, nil, execution.run.Engine, execution.journal, err, stderr, gracePeriod)
	}
	startupURL := consoleURL(listener.Addr().(*net.TCPAddr).Port, options.noAutoplay)
	server := &http.Server{Handler: serveHandler(apiHandler, false), ReadHeaderTimeout: 5 * time.Second}
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- server.Serve(listener) }()
	if _, err := fmt.Fprintln(stdout, startupURL); err != nil {
		_, _ = fmt.Fprintf(stderr, "write startup URL: %v\n", err)
		return finishServe(apiHandler, server, execution.run.Engine, execution.journal, err, stderr, gracePeriod, serveErrors)
	}
	if options.open {
		if err := opener(startupURL); err != nil {
			return finishServe(apiHandler, server, execution.run.Engine, execution.journal, fmt.Errorf("open operations console: %w", err), stderr, gracePeriod, serveErrors)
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
	return finishServe(apiHandler, server, execution.run.Engine, execution.journal, runtimeErr, stderr, gracePeriod, serveErrors)
}

func parseDemoOptions(args []string, stdout, stderr io.Writer) (demoOptions, int) {
	options := demoOptions{port: 8080}
	flags := flag.NewFlagSet("demo", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.IntVar(&options.port, "port", options.port, "loopback TCP port")
	flags.BoolVar(&options.open, "open", false, "open the operations console")
	flags.BoolVar(&options.noAutoplay, "no-autoplay", false, "disable scenario autoplay")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, demoUsage)
			return demoOptions{help: true}, exitOK
		}
		_, _ = fmt.Fprintln(stderr, err)
		_, _ = io.WriteString(stderr, demoUsage)
		return demoOptions{}, exitUsage
	}
	if flags.NArg() != 0 || options.port < 0 || options.port > 65535 {
		_, _ = io.WriteString(stderr, demoUsage)
		return demoOptions{}, exitUsage
	}
	return options, exitOK
}
