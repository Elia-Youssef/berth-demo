package main

import (
	"fmt"
	"os/exec"
	"runtime"
)

type browserOpener func(string) error

func openBrowser(target string) error {
	var command *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		command = exec.Command("rundll32", "url.dll,FileProtocolHandler", target)
	case "darwin":
		command = exec.Command("open", target)
	default:
		command = exec.Command("xdg-open", target)
	}
	return startBrowserCommand(command)
}

func startBrowserCommand(command *exec.Cmd) error {
	if err := command.Start(); err != nil {
		return fmt.Errorf("launch browser: %w", err)
	}
	if err := command.Process.Release(); err != nil {
		return fmt.Errorf("release browser process: %w", err)
	}
	return nil
}
