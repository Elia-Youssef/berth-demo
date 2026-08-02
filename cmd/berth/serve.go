package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/api"
	"github.com/Elia-Youssef/berth-demo/internal/console"
	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

const (
	serveUsage              = "usage: berth serve [--port PORT] [--journal PATH] [--engine fenced] [--open] [--no-autoplay] [--no-ui]\n"
	httpShutdownGracePeriod = 5 * time.Second
)

type serveOptions struct {
	port       int
	journal    singlePathValue
	engine     string
	noUI       bool
	open       bool
	noAutoplay bool
	help       bool
}

type ownedJournal struct {
	file      *os.File
	path      string
	temporary bool
}

type acknowledgingTerminator struct{}

func (acknowledgingTerminator) Terminate(ctx context.Context, _ core.Evictable) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func runServe(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runServeWithGracePeriodAndOpener(ctx, args, stdout, stderr, httpShutdownGracePeriod, openBrowser)
}

func runServeWithGracePeriod(ctx context.Context, args []string, stdout, stderr io.Writer, gracePeriod time.Duration) int {
	return runServeWithGracePeriodAndOpener(ctx, args, stdout, stderr, gracePeriod, openBrowser)
}

func runServeWithGracePeriodAndOpener(ctx context.Context, args []string, stdout, stderr io.Writer, gracePeriod time.Duration, opener browserOpener) int {
	options, code := parseServeOptions(args, stdout, stderr)
	if code != exitOK || options.help {
		return code
	}
	if ctx.Err() != nil {
		return exitOK
	}

	owned, err := openServeJournal(options.journal.value)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "open journal: %v\n", err)
		return exitRuntime
	}

	fenced, decoder, err := openFencedEngine(owned.file)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "initialize journal: %v\n", err)
		if cleanupErr := owned.release(); cleanupErr != nil {
			_, _ = fmt.Fprintf(stderr, "clean up journal: %v\n", cleanupErr)
		}
		return exitRuntime
	}

	apiHandler, err := api.NewHandler(api.HandlerConfig{Engine: fenced, Decoder: decoder})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "initialize HTTP API: %v\n", err)
		return finishServe(nil, nil, fenced, owned, err, stderr, gracePeriod)
	}
	handler := serveHandler(apiHandler, options.noUI)

	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(options.port)))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "listen on loopback: %v\n", err)
		return finishServe(apiHandler, nil, fenced, owned, err, stderr, gracePeriod)
	}
	selectedPort := listener.Addr().(*net.TCPAddr).Port
	startupURL := fmt.Sprintf("http://127.0.0.1:%d/", selectedPort)

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	serveErrors := make(chan error, 1)
	go func() {
		serveErrors <- server.Serve(listener)
	}()
	if _, err := fmt.Fprintln(stdout, startupURL); err != nil {
		_, _ = fmt.Fprintf(stderr, "write startup URL: %v\n", err)
		return finishServe(apiHandler, server, fenced, owned, err, stderr, gracePeriod, serveErrors)
	}
	if options.open {
		if err := opener(startupURL); err != nil {
			err = fmt.Errorf("open operations console: %w", err)
			return finishServe(apiHandler, server, fenced, owned, err, stderr, gracePeriod, serveErrors)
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

	return finishServe(apiHandler, server, fenced, owned, runtimeErr, stderr, gracePeriod, serveErrors)
}

func parseServeOptions(args []string, stdout, stderr io.Writer) (serveOptions, int) {
	options := serveOptions{port: 8080, engine: "fenced"}
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.IntVar(&options.port, "port", options.port, "loopback TCP port")
	flags.Var(&options.journal, "journal", "journal path")
	flags.StringVar(&options.engine, "engine", options.engine, "engine implementation")
	flags.BoolVar(&options.noUI, "no-ui", false, "serve only the HTTP API")
	flags.BoolVar(&options.open, "open", false, "open the operations console")
	flags.BoolVar(&options.noAutoplay, "no-autoplay", false, "disable scenario autoplay")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, serveUsage)
			return serveOptions{help: true}, exitOK
		}
		_, _ = fmt.Fprintln(stderr, err)
		_, _ = io.WriteString(stderr, serveUsage)
		return serveOptions{}, exitUsage
	}
	if flags.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "serve does not accept positional arguments")
		_, _ = io.WriteString(stderr, serveUsage)
		return serveOptions{}, exitUsage
	}
	if options.port < 0 || options.port > 65535 {
		_, _ = fmt.Fprintln(stderr, "port must be between 0 and 65535")
		return serveOptions{}, exitUsage
	}
	if options.journal.count > 1 || options.journal.count == 1 && options.journal.value == "" {
		_, _ = fmt.Fprintln(stderr, "--journal must be specified at most once with a non-empty path")
		return serveOptions{}, exitUsage
	}
	if options.open && options.noUI {
		_, _ = fmt.Fprintln(stderr, "--open cannot be combined with --no-ui")
		return serveOptions{}, exitUsage
	}
	switch options.engine {
	case "fenced":
	case "naive":
		_, _ = fmt.Fprintln(stderr, "the naive engine is a recognized feature that is unavailable in this phase")
		return serveOptions{}, exitFeatureUnavailable
	default:
		_, _ = fmt.Fprintf(stderr, "unknown engine %q\n", options.engine)
		return serveOptions{}, exitUsage
	}
	if options.noAutoplay {
		_, _ = fmt.Fprintln(stderr, "autoplay control is a recognized feature that is unavailable in this phase")
		return serveOptions{}, exitFeatureUnavailable
	}
	return options, exitOK
}

func serveHandler(apiHandler *api.Handler, noUI bool) http.Handler {
	if noUI {
		return apiHandler
	}
	consoleHandler := console.NewHandler()
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasPrefix(request.URL.Path, "/api") || strings.HasPrefix(request.URL.Path, "/healthz") {
			apiHandler.ServeHTTP(writer, request)
			return
		}
		if request.URL.Path == "/" || strings.HasPrefix(request.URL.Path, "/assets/") {
			consoleHandler.ServeHTTP(writer, request)
			return
		}
		apiHandler.ServeHTTP(writer, request)
	})
}

func openServeJournal(path string) (*ownedJournal, error) {
	if path == "" {
		file, err := os.CreateTemp(os.TempDir(), "berth-*.journal")
		if err != nil {
			return nil, err
		}
		return &ownedJournal{file: file, path: file.Name(), temporary: true}, nil
	}
	cleaned := filepath.Clean(path)
	file, err := os.OpenFile(cleaned, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &ownedJournal{file: file, path: cleaned}, nil
}

func openFencedEngine(file *os.File) (*engine.Fenced, *api.Decoder, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}

	firstSequence := uint64(0)
	var decoder *api.Decoder
	recovering := info.Size() != 0
	if recovering {
		state, result, recoverErr := journal.Recover(file)
		if recoverErr != nil {
			return nil, nil, recoverErr
		}
		if len(result.Frames) != 0 {
			last := result.Frames[len(result.Frames)-1].Seq
			if last == math.MaxUint64 {
				return nil, nil, engine.ErrSequenceExhausted
			}
			firstSequence = last + 1
		}
		decoder, err = api.NewDecoderFromState(firstSequence, state)
		if err != nil {
			return nil, nil, err
		}
	} else {
		decoder = api.NewDecoder(firstSequence)
	}

	config := engine.Config{
		Journal:            file,
		Origin:             0,
		FirstSequence:      firstSequence,
		Terminator:         acknowledgingTerminator{},
		QueueCapacity:      64,
		ReorderWindow:      8192,
		BatchSize:          64,
		BatchWait:          0,
		TerminationRetry:   10 * time.Millisecond,
		TerminationTimeout: time.Second,
	}
	if recovering {
		fenced, _, recoverErr := engine.RecoverFenced(config)
		return fenced, decoder, recoverErr
	}
	fenced, err := engine.NewFenced(config)
	return fenced, decoder, err
}

func finishServe(handler *api.Handler, server *http.Server, fenced *engine.Fenced, owned *ownedJournal, initial error, stderr io.Writer, gracePeriod time.Duration, serveChannels ...<-chan error) int {
	runtimeErr := initial
	var handlerDone chan error
	if handler != nil {
		handlerDone = make(chan error, 1)
		go func() {
			handlerDone <- handler.Shutdown(context.Background())
		}()
	}
	if server != nil {
		shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), gracePeriod)
		shutdownErr := server.Shutdown(shutdownContext)
		cancelShutdown()
		if shutdownErr != nil {
			if closeErr := server.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) && runtimeErr == nil {
				runtimeErr = fmt.Errorf("force-close HTTP server: %w", closeErr)
			}
			if !errors.Is(shutdownErr, context.DeadlineExceeded) && !errors.Is(shutdownErr, context.Canceled) && runtimeErr == nil {
				runtimeErr = fmt.Errorf("shut down HTTP server: %w", shutdownErr)
			}
		}
	}
	if handlerDone != nil {
		if err := <-handlerDone; err != nil && runtimeErr == nil {
			runtimeErr = fmt.Errorf("shut down HTTP API: %w", err)
		}
	}
	if len(serveChannels) != 0 && serveChannels[0] != nil {
		if err := <-serveChannels[0]; !errors.Is(err, http.ErrServerClosed) && runtimeErr == nil {
			runtimeErr = fmt.Errorf("serve HTTP: %w", err)
		}
	}
	if fenced != nil {
		if err := fenced.Shutdown(context.Background()); err != nil && runtimeErr == nil {
			runtimeErr = fmt.Errorf("shut down engine: %w", err)
		}
	}
	if owned != nil {
		if err := owned.release(); err != nil && runtimeErr == nil {
			runtimeErr = fmt.Errorf("release journal: %w", err)
		}
	}
	if runtimeErr != nil {
		_, _ = fmt.Fprintln(stderr, runtimeErr)
		return exitRuntime
	}
	return exitOK
}

func (j *ownedJournal) release() error {
	if j == nil {
		return nil
	}
	var released error
	if j.file != nil {
		released = j.file.Close()
		j.file = nil
	}
	if j.temporary {
		if err := os.Remove(j.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			released = errors.Join(released, err)
		}
	}
	return released
}
