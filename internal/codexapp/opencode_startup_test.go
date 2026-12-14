package codexapp

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestOpenCodeStartupDiagnostics(t *testing.T) {
	for _, mode := range []string{"exit", "stdout", "tail", "scanner", "timeout", "ready", "v2_ready", "v2_delayed_password"} {
		t.Run(mode, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestOpenCodeStartupHelperProcess$")
			cmd.Env = append(os.Environ(), "LCROOM_OPENCODE_STARTUP_HELPER="+mode)
			if mode == "v2_ready" {
				cmd.Env = withEnvOverride(cmd.Env, "OPENCODE_PASSWORD", "startup-secret")
			}
			if mode == "v2_delayed_password" {
				cmd.Env = withEnvOverride(cmd.Env, "OPENCODE_PASSWORD", "")
				cmd.Env = withEnvOverride(cmd.Env, "OPENCODE_SERVER_PASSWORD", "")
			}
			timeout := 5 * time.Second
			if mode == "timeout" {
				timeout = time.Second
			}
			if mode == "v2_ready" || mode == "v2_delayed_password" {
				url, password, v2, exited, err := startOpenCodeServerCommandWithAuth(cmd, timeout)
				if err != nil {
					t.Fatal(err)
				}
				wantPassword := "startup-secret"
				if mode == "v2_delayed_password" {
					wantPassword = openCodeServerPasswordFromEnv(cmd.Env)
					if wantPassword == "" {
						t.Fatal("startup did not inject a password before launching the server")
					}
				}
				if url != "http://127.0.0.1:45678" || password != wantPassword || !v2 {
					t.Fatalf("v2 startup = (%q, password set=%t, v2=%t)", url, password != "", v2)
				}
				_ = cmd.Process.Kill()
				<-exited
				return
			}
			url, exited, err := startOpenCodeServerCommand(cmd, timeout)
			if mode == "ready" {
				if err != nil {
					t.Fatal(err)
				}
				if url != "http://127.0.0.1:12345" {
					t.Fatalf("URL = %q", url)
				}
				_ = cmd.Process.Kill()
				<-exited
				return
			}
			if err == nil || !strings.Contains(err.Error(), "recognizable startup diagnosis") {
				t.Fatalf("startup error = %v, want server diagnosis", err)
			}
			if cmd.ProcessState == nil {
				t.Fatal("failed server was not reaped")
			}
			if mode == "timeout" && !strings.Contains(err.Error(), "timed out") {
				t.Fatalf("error = %v, want timeout", err)
			}
			if mode == "scanner" && !strings.Contains(err.Error(), "token too long") {
				t.Fatalf("error = %v, want scanner failure", err)
			}
			if mode == "tail" {
				if strings.Contains(err.Error(), "discard this old line") {
					t.Fatalf("retained old output: %v", err)
				}
				if len(err.Error()) > threadAdminStderrLimit+200 {
					t.Fatalf("unbounded error: %d bytes", len(err.Error()))
				}
			}
		})
	}
}

func TestOpenCodeStartupHelperProcess(t *testing.T) {
	mode := os.Getenv("LCROOM_OPENCODE_STARTUP_HELPER")
	if mode == "" {
		return
	}
	if mode == "ready" {
		fmt.Fprintln(os.Stdout, openCodeListeningPrefix+"http://127.0.0.1:12345/")
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	if mode == "v2_ready" {
		fmt.Fprintln(os.Stdout, "server password startup-secret")
		fmt.Fprintln(os.Stdout, "server listening on http://127.0.0.1:45678/")
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	if mode == "v2_delayed_password" {
		fmt.Fprintln(os.Stdout, "server listening on http://127.0.0.1:45678/")
		time.Sleep(time.Second)
		fmt.Fprintln(os.Stdout, "server password "+os.Getenv("OPENCODE_SERVER_PASSWORD"))
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	if mode == "tail" {
		fmt.Fprintln(os.Stderr, "discard this old line")
		fmt.Fprintln(os.Stderr, strings.Repeat("x", 2*threadAdminStderrLimit))
	}
	output := os.Stderr
	if mode == "stdout" {
		output = os.Stdout
	}
	fmt.Fprintln(output, "recognizable startup diagnosis")
	if mode == "scanner" {
		fmt.Fprintln(os.Stderr, strings.Repeat("x", 2*1024*1024))
		time.Sleep(time.Minute)
	}
	if mode == "timeout" {
		time.Sleep(time.Minute)
	}
	os.Exit(1)
}
