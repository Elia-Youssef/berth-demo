package main

import (
	"os"
	"os/exec"
	"testing"
)

func TestStartBrowserCommandReleasesProcess(t *testing.T) {
	command := exec.Command(os.Args[0], "-test.run=^$")
	if err := startBrowserCommand(command); err != nil {
		t.Fatalf("startBrowserCommand() error = %v", err)
	}
}
