// Package main launches all 6 Blinkut microservices (inventory, checkout, catalog,
// notifier, aiops, and gateway) inside a single container or local terminal.
// This enables zero-cold-start, single-Web-Service deployment on Render's Free Tier
// as well as one-command local execution on Windows/Linux/macOS.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
)

type serviceSpec struct {
	name string
	pkg  string
	port string
	env  map[string]string
}

func main() {
	log := logger.New("allinone", slog.LevelInfo, os.Stdout)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	gatewayPort := envOrDefault("PORT", "8080")
	binDir := strings.TrimSpace(os.Getenv("BLINKUT_BIN_DIR"))
	if binDir == "" {
		if exe, err := os.Executable(); err == nil {
			candidate := filepath.Dir(exe)
			if hasBinary(candidate, "gateway") {
				binDir = candidate
			}
		}
		if binDir == "" && hasBinary("/usr/local/bin", "gateway") {
			binDir = "/usr/local/bin"
		}
	}

	if envBool("RUN_MIGRATIONS_ON_BOOT", false) {
		log.Info("running migrations before starting services")
		if err := runOneShot(ctx, binDir, "migrate", "./cmd/migrate"); err != nil {
			log.Error("boot migrations failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}

	if envBool("RUN_SEED_ON_BOOT", false) {
		log.Info("running idempotent seed before starting services")
		if err := runOneShot(ctx, binDir, "seed", "./cmd/seed"); err != nil {
			log.Error("boot seed failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}

	invPort := allocPort("INVENTORY_PORT", "18081")
	chkPort := allocPort("CHECKOUT_PORT", "18082")
	catPort := allocPort("CATALOG_PORT", "18083")
	notPort := allocPort("NOTIFIER_PORT", "18084")
	aioPort := allocPort("AIOPS_PORT", "18085")

	internalEnv := map[string]string{
		"INVENTORY_URL": "http://127.0.0.1:" + invPort,
		"CHECKOUT_URL":  "http://127.0.0.1:" + chkPort,
		"CATALOG_URL":   "http://127.0.0.1:" + catPort,
		"NOTIFIER_URL":  "http://127.0.0.1:" + notPort,
		"AIOPS_URL":     "http://127.0.0.1:" + aioPort,
		"GATEWAY_URL":   "http://127.0.0.1:" + gatewayPort,
	}

	backends := []serviceSpec{
		{name: "inventory", pkg: "./cmd/inventory", port: invPort},
		{name: "checkout", pkg: "./cmd/checkout", port: chkPort, env: map[string]string{"INVENTORY_URL": internalEnv["INVENTORY_URL"]}},
		{name: "catalog", pkg: "./cmd/catalog", port: catPort},
		{name: "notifier", pkg: "./cmd/notifier", port: notPort},
		{name: "aiops", pkg: "./cmd/aiops", port: aioPort, env: internalEnv},
	}

	errCh := make(chan error, len(backends)+1)
	var wg sync.WaitGroup
	var cmdsMu sync.Mutex
	var cmds []*exec.Cmd

	startSvc := func(spec serviceSpec) {
		cmd := buildCommand(ctx, binDir, spec.name, spec.pkg)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		cmd.Env = mergeEnv(os.Environ(), spec.port, spec.env)

		if err := cmd.Start(); err != nil {
			errCh <- fmt.Errorf("start %s: %w", spec.name, err)
			return
		}
		cmdsMu.Lock()
		cmds = append(cmds, cmd)
		cmdsMu.Unlock()

		log.Info("started service", slog.String("service", spec.name), slog.String("port", spec.port), slog.Int("pid", cmd.Process.Pid))
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := cmd.Wait()
			if ctx.Err() == nil {
				errCh <- fmt.Errorf("service %s exited unexpectedly: %v", spec.name, err)
			}
		}()
	}

	for _, svc := range backends {
		startSvc(svc)
	}

	// Wait briefly for core backend HTTP listeners before opening public gateway traffic.
	waitReady(ctx, []string{
		internalEnv["INVENTORY_URL"] + "/healthz",
		internalEnv["CHECKOUT_URL"] + "/healthz",
		internalEnv["CATALOG_URL"] + "/healthz",
	}, 20*time.Second)

	gwEnv := make(map[string]string, len(internalEnv)+1)
	for k, v := range internalEnv {
		gwEnv[k] = v
	}
	if os.Getenv("GRAFANA_URL") == "" {
		gwEnv["GRAFANA_URL"] = "disabled"
	}

	startSvc(serviceSpec{
		name: "gateway",
		pkg:  "./cmd/gateway",
		port: gatewayPort,
		env:  gwEnv,
	})

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received; stopping all services")
	case err := <-errCh:
		log.Error("allinone runtime failure", slog.String("error", err.Error()))
		stop()
	}

	cmdsMu.Lock()
	for _, c := range cmds {
		if c.Process != nil {
			_ = c.Process.Signal(os.Interrupt)
		}
	}
	cmdsMu.Unlock()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Info("all services stopped cleanly")
	case <-time.After(10 * time.Second):
		cmdsMu.Lock()
		for _, c := range cmds {
			if c.Process != nil {
				_ = c.Process.Kill()
			}
		}
		cmdsMu.Unlock()
	}
}

func runOneShot(ctx context.Context, binDir, name, pkg string) error {
	cmd := buildCommand(ctx, binDir, name, pkg)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func buildCommand(ctx context.Context, binDir, name, pkg string) *exec.Cmd {
	if binDir != "" {
		binPath := filepath.Join(binDir, binaryName(name))
		if _, err := os.Stat(binPath); err == nil {
			return exec.CommandContext(ctx, binPath)
		}
	}
	return exec.CommandContext(ctx, "go", "run", pkg)
}

func hasBinary(dir, name string) bool {
	_, err := os.Stat(filepath.Join(dir, binaryName(name)))
	return err == nil
}

func binaryName(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}

func mergeEnv(base []string, port string, overrides map[string]string) []string {
	m := make(map[string]string, len(base)+len(overrides)+1)
	order := make([]string, 0, len(base)+len(overrides)+1)
	for _, kv := range base {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if _, exists := m[k]; !exists {
			order = append(order, k)
		}
		m[k] = v
	}
	set := func(k, v string) {
		if _, exists := m[k]; !exists {
			order = append(order, k)
		}
		m[k] = v
	}
	set("PORT", port)
	for k, v := range overrides {
		set(k, v)
	}
	out := make([]string, 0, len(order))
	for _, k := range order {
		out = append(out, k+"="+m[k])
	}
	return out
}

func waitReady(ctx context.Context, urls []string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	cli := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) && ctx.Err() == nil {
		allUp := true
		for _, u := range urls {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if err != nil {
				allUp = false
				break
			}
			resp, err := cli.Do(req)
			if err != nil {
				allUp = false
				break
			}
			resp.Body.Close()
			if resp.StatusCode >= 400 {
				allUp = false
				break
			}
		}
		if allUp {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			return b
		}
	}
	return fallback
}

func allocPort(envKey, preferred string) string {
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		return v
	}
	if ln, err := net.Listen("tcp", "127.0.0.1:"+preferred); err == nil {
		_ = ln.Close()
		return preferred
	}
	if ln, err := net.Listen("tcp", "127.0.0.1:0"); err == nil {
		addr := ln.Addr().(*net.TCPAddr)
		_ = ln.Close()
		return strconv.Itoa(addr.Port)
	}
	return preferred
}
