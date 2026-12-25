package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

type step struct {
	node   host
	action string
}

func (s step) id() string {
	return s.node.name + "-" + strings.ReplaceAll(strings.TrimSuffix(s.action, " --yes"), " ", "-")
}
func (s step) sensitive() bool { return strings.HasSuffix(s.action, " --yes") }
func (s step) probe() bool {
	return strings.HasPrefix(s.action, "status") || strings.HasSuffix(s.action, "-check") || s.action == "quorum"
}

func schedule(nodes []host, count int, status bool) []step {
	apps, infra, kafka := nodes[:2], nodes[2], nodes[3]
	var steps []step
	add := func(n host, actions ...string) {
		for _, a := range actions {
			steps = append(steps, step{n, a})
		}
	}
	if !status {
		for _, n := range nodes {
			add(n, "build")
		}
		for _, n := range nodes[:3] {
			add(n, "coordination-up")
		}
		for _, n := range nodes[:3] {
			add(n, "quorum")
		}
		add(infra, "up", "temporal-init --yes", "up --temporal", "temporal-namespace-init --yes")
		add(kafka, "kafka-format --yes", "up")
		for _, n := range nodes[4:] {
			add(n, "up")
		}
		add(apps[0], "migrate --yes")
		for _, n := range apps {
			add(n, "up", "app-check", "storage-check")
			if count > 1 {
				add(n, fmt.Sprintf("scale-analytics --processors %d", count))
			}
		}
	}
	for _, n := range apps {
		add(n, "status", "app-check", "storage-check")
	}
	add(infra, "status --temporal", "cluster-check")
	for _, n := range nodes[3:] {
		add(n, "status", "cluster-check")
	}
	return steps
}

func (o options) execute(steps []step, invoke func(step) error) error {
	pending := o.path("pending")
	blocked := ""
	if exists(pending) && !steps[0].probe() {
		b, err := os.ReadFile(pending)
		if err != nil {
			return err
		}
		blocked = string(b)
		if blocked == "" || o.retry != blocked {
			return fmt.Errorf("inspect the interrupted initialization %s before resuming with --retry %s", blocked, blocked)
		}
	} else if o.retry != "" {
		return errors.New("no pending initialization. Remove --retry")
	}
	for i, s := range steps {
		done := o.path("done-" + s.id())
		if !s.probe() && exists(done) {
			if err := pin(done, s.id(), false); err != nil {
				return err
			}
			if s.id() == blocked {
				return errors.New("conflicting completion markers. Check pending and completed steps")
			}
			continue
		}
		fmt.Printf("[%d/%d] %s  %s\n", i+1, len(steps), s.node.name, s.action)
		if s.sensitive() {
			if err := pin(pending, s.id(), true); err != nil {
				return err
			}
		}
		if err := invoke(s); err != nil {
			if s.sensitive() {
				return fmt.Errorf("%s failed. Inspect the target before using --retry %s: %w", s.id(), s.id(), err)
			}
			return fmt.Errorf("%s failed: %w", s.id(), err)
		}
		if s.sensitive() {
			if err := os.Rename(pending, done); err != nil {
				return err
			}
		} else if !s.probe() {
			if err := pin(done, s.id(), true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o options) deploy(ctx context.Context, nodes []host, sha, commit string, status bool) error {
	if !status {
		if err := o.distribute(ctx, nodes, sha, commit); err != nil {
			return err
		}
	}
	for _, n := range nodes {
		fmt.Println("Checking", n.name, n.ip)
		verify := fmt.Sprintf("python3 -B -m tools.self_managed_deploy.config_release verify --directory %s/release-1 --node %s --manifest-sha256 %s --on-host", o.state, n.name, sha)
		if !status && !exists(o.path("done-"+n.name+"-build")) {
			verify += " --prepare-storage"
		}
		if err := o.remote(ctx, n, o.guard(sha)+verify+"\n"+o.command(step{n, "preflight"}), nil); err != nil {
			return fmt.Errorf("%s verification failed. Check mounts, file permissions and Compose: %w", n.name, err)
		}
	}
	err := o.execute(schedule(nodes, o.processors, status), func(s step) error {
		command := o.guard(sha) + o.command(s)
		for attempt := 1; ; attempt++ {
			err := o.remote(ctx, s.node, command, nil)
			if err == nil || !s.probe() || attempt >= 18 {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
			}
		}
	})
	if err != nil {
		return err
	}
	fmt.Println("Private cluster checks passed. Verify admin access, registration, load balancer and event delivery before routing traffic.")
	return nil
}

func (o options) command(s step) string {
	file := o.path("release-1/" + s.node.name + ".json")
	if s.action == "quorum" {
		return `for service in etcd zookeeper; do
 id=$(docker compose -f ` + file + ` ps -q "$service")
 test -n "$id"
 test "$(docker inspect --format '{{.State.Health.Status}}' "$id")" = healthy
done
docker compose -f ` + file + ` exec -T etcd etcdctl endpoint health --cluster`
	}
	return "bin/self-managed-deploy --compose " + file + " " + s.action
}

func (o options) guard(sha string) string {
	return "cd " + o.repo + "\ntest \"$(cat " + o.path("owner") + ")\" = " + sha + "\n"
}

func (o options) source(ctx context.Context) (string, error) {
	tracked := exec.CommandContext(ctx, "git", "ls-files", "--error-unmatch", "bin/deploy-compact", "tools/self_managed_deploy/compact.py", "bin/self-managed-deploy")
	if tracked.Run() != nil {
		return "", errors.New("commit the installer and compact deployment tools locally before installing")
	}
	status, err := exec.CommandContext(ctx, "git", "status", "--porcelain", "--untracked-files=normal").Output()
	if err != nil || len(status) > 0 {
		return "", errors.New("install from a clean, reviewed Git checkout. Local commits are sufficient")
	}
	rev, err := exec.CommandContext(ctx, "git", "rev-parse", "--verify", "HEAD").Output()
	if err != nil {
		return "", err
	}
	commit := strings.TrimSpace(string(rev))

	return commit, nil
}
