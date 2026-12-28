// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// container runs a server in Docker, on the host's network.
type container struct {
	id     string
	exited chan struct{}
}

func (c *container) run(ctx context.Context, args ...string) error {
	out, err := exec.CommandContext(ctx, "docker", append([]string{"run", "-d", "--network", "host"}, args...)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker run: %w: %s", err, out)
	}
	lines := strings.Fields(string(out))
	c.id, c.exited = lines[len(lines)-1], make(chan struct{})
	go func() {
		_ = exec.Command("docker", "wait", c.id).Run()
		close(c.exited)
	}()
	return nil
}

// logs are the last lines of the server's output.
func (c *container) logs() string {
	out, _ := exec.Command("docker", "logs", "--tail", "40", c.id).CombinedOutput()
	return string(out)
}

func (c *container) stop() {
	if c.id != "" {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = exec.CommandContext(ctx, "docker", "rm", "-f", "-v", c.id).Run()
	}
}
