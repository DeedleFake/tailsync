package main

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("TAILSYNC_RUN_MAIN") == "1" {
		os.Args = append([]string{"tailsync"}, strings.Fields(os.Getenv("TAILSYNC_ARGS"))...)
		flag.CommandLine = flag.NewFlagSet("tailsync", flag.ExitOnError)
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runMain(t *testing.T, env []string, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "TAILSYNC_RUN_MAIN=1", "TAILSYNC_TESTING=", "TAILSYNC_ARGS="+strings.Join(args, " "))
	cmd.Env = append(cmd.Env, env...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		return out.String(), exit.ExitCode()
	}
	if err != nil {
		t.Fatal(err)
	}
	return out.String(), 0
}

func TestUsage(t *testing.T) {
	want, err := os.ReadFile("testdata/usage.txt")
	if err != nil {
		t.Fatal(err)
	}
	out, code := runMain(t, nil, "-h")
	if code != 0 {
		t.Fatalf("exit %d", code)
	}
	if out != string(want) {
		t.Fatalf("usage changed:\n%s", out)
	}
}

func TestFlagErrors(t *testing.T) {
	dir := t.TempDir()
	tests := []struct {
		name string
		env  []string
		args []string
		code int
		want string
	}{
		{"missing dir", nil, nil, 2, "error: -dir is required\nUsage of tailsync:\n"},
		{"plain and tsnet", []string{"TAILSYNC_TESTING=1"}, []string{"-dir", dir, "-plain", "-tsnet"}, 2, "error: -plain and -tsnet are mutually exclusive\n"},
		{"plain without testing env", nil, []string{"-dir", dir, "-plain"}, 2, "error: -plain requires TAILSYNC_TESTING=1 (testing only)\n"},
		{"bad mesh tag", nil, []string{"-dir", dir, "-mesh-tag", "server"}, 1, `level=ERROR msg=config err="mesh tag \"server\": tags must start with 'tag:'"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out, code := runMain(t, tc.env, tc.args...)
			if code != tc.code {
				t.Fatalf("exit %d want %d: %s", code, tc.code, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Fatalf("output %q does not contain %q", out, tc.want)
			}
		})
	}
}
