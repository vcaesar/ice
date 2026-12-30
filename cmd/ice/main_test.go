package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/vcaesar/ice/cmd/ice/cmd"
)

func TestMainHelp(t *testing.T) {
	var out bytes.Buffer
	cmd.RootCmd.SetOut(&out)
	cmd.RootCmd.SetArgs([]string{"--help"})
	main()

	if !strings.Contains(out.String(), "command-line tool to interact with an ice file") {
		t.Fatalf("unexpected help output: %q", out.String())
	}
}
