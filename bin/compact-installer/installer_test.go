package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func example(t *testing.T) []host {
	t.Helper()
	c := cluster{Layout: "compact", Apps: map[string]string{"app-1": "10.0.0.1", "app-2": "10.0.0.2"}, Infra: "10.0.0.3", Kafka: "10.0.0.4", CH: []string{"10.0.0.5", "10.0.0.6"}, Roots: map[string]string{"infra": "/mnt/infra", "kafka": "/mnt/kafka", "clickhouse": "/mnt/ch"}}
	hosts, err := c.hosts()
	if err != nil {
		t.Fatal(err)
	}
	return hosts
}

func TestInstallOrder(t *testing.T) {
	for _, count := range []int{5, 6} {
		nodes := example(t)[:count]
		var got []string
		for _, s := range schedule(nodes, 3, false) {
			if s.action == "build" || (s.probe() && s.action != "quorum") {
				continue
			}
			got = append(got, s.node.name+" "+s.action)
		}
		want := []string{"app-1 coordination-up", "app-2 coordination-up", "infra coordination-up", "app-1 quorum", "app-2 quorum", "infra quorum", "infra up", "infra temporal-init --yes", "infra up --temporal", "infra temporal-namespace-init --yes", "kafka kafka-format --yes", "kafka up", "ch-1 up"}
		if count == 6 {
			want = append(want, "ch-2 up")
		}
		want = append(want, "app-1 migrate --yes", "app-1 up", "app-1 scale-analytics --processors 3", "app-2 up", "app-2 scale-analytics --processors 3")
		if !slices.Equal(got, want) {
			t.Fatalf("unexpected sequence: %v", got)
		}
	}
}

func TestInterruptedInstall(t *testing.T) {
	nodes := example(t)
	for _, failed := range []string{"infra-temporal-init", "kafka-kafka-format", "app-1-migrate"} {
		t.Run(failed, func(t *testing.T) {
			o := options{state: t.TempDir()}
			steps := schedule(nodes, 2, false)
			seen := map[string]int{}
			invoke := func(s step) error {
				seen[s.id()]++
				if s.id() == failed && seen[s.id()] == 1 {
					return errors.New("lost SSH connection")
				}
				return nil
			}
			if err := o.execute(steps, invoke); err == nil || seen["app-1-up"] != 0 {
				t.Fatal("continued after a failed initialization")
			}
			for _, retry := range []string{"", "wrong-step"} {
				o.retry = retry
				if err := o.execute(steps, invoke); err == nil || seen[failed] != 1 {
					t.Fatal("repeated an ambiguous operation")
				}
			}
			o.retry = failed
			if err := o.execute(steps, invoke); err != nil {
				t.Fatal(err)
			}
			o.retry = ""
			if err := o.execute(steps, invoke); err != nil {
				t.Fatal(err)
			}
			if seen[failed] != 2 || seen["app-1-up"] != 1 || seen["app-1-build"] != 1 || seen["kafka-cluster-check"] != 2 {
				t.Fatal(seen)
			}
		})
	}
}

func TestPerNodeFilesAndReadOnlyChecks(t *testing.T) {
	o := options{state: t.TempDir()}
	nodes := example(t)
	for i, n := range nodes {
		want := []string{"release-1/" + manifest, "release-1/" + n.name + ".json"}
		if i < 2 {
			want = append(want, geo)
		}
		if got := o.files(n); !slices.Equal(got, want) {
			t.Fatalf("unexpected files for %s: %v", n.name, got)
		}
	}
	for _, s := range schedule(nodes, 5, true) {
		if !s.probe() || strings.Contains(o.command(s), "--yes") {
			t.Fatalf("unexpected status command: %s", s.action)
		}
	}
}

func TestUnsafeArguments(t *testing.T) {
	for _, path := range []string{"/", "/tmp/../foo", "~/repo", "/srv/repo;id", "/home/a b", "/tmp/$(id)", "/repo\ntrue"} {
		if safePath(path) {
			t.Fatalf("accepted unsafe shell path %q", path)
		}
	}
	for _, args := range [][]string{{"install", "--user=-oProxyCommand=x"}, {"install", "--ingress=direct"}, {"install", "--processors=33"}} {
		if err := run(context.Background(), args); err == nil || errors.Is(err, os.ErrNotExist) {
			t.Fatalf("did not reject %q before reading configuration: %v", args, err)
		}
	}
}

func TestStateGuards(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "pin")
	if err := pin(file, "old", true); err != nil {
		t.Fatal(err)
	}
	if err := pin(file, "new", true); err == nil {
		t.Fatal("accepted changed inputs")
	}
	if err := pin(file, "old", false); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	if private(file, false) == nil {
		t.Fatal("accepted a publicly readable credential file")
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	if private(link, false) == nil {
		t.Fatal("accepted a symlink")
	}
}

func TestSSHDistribution(t *testing.T) {
	tmp := t.TempDir()
	o := options{user: "ubuntu", repo: "/opt/posthog", state: tmp}
	if err := os.Mkdir(o.path("release-1"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(o.path("share"), 0700); err != nil {
		t.Fatal(err)
	}
	nodes := example(t)
	for _, n := range nodes {
		for _, file := range o.files(n) {
			if err := os.WriteFile(o.path(file), []byte("fixture-"+file+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.WriteFile(o.path("git"), []byte("#!/bin/sh\necho archive\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(o.path("ssh"), []byte(`#!/bin/bash
set -eu
args="$*"
[[ "$args" == *StrictHostKeyChecking=yes* && "$args" != *fixture-* ]]
target="${@: -2:1}"
[[ "$target" != "$BLOCK" ]] || exit 1
bash -n -c "${@: -1}"
cat >> "$TMP_DEST/$target"
`), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", tmp+":"+os.Getenv("PATH"))
	t.Setenv("TMP_DEST", tmp)
	t.Setenv("BLOCK", "ubuntu@"+nodes[5].ip)
	ctx := context.Background()
	if err := o.distribute(ctx, nodes, "digest", "revision"); err == nil {
		t.Fatal("ignored failed preflight")
	}
	if data, err := os.ReadFile(o.path("ubuntu@" + nodes[0].ip)); err != nil || len(data) > 0 {
		t.Fatal("sent data before checking all hosts", err)
	}
	t.Setenv("BLOCK", "")
	for i := 0; i < 2; i++ {
		if err := o.distribute(ctx, nodes, "digest", "revision"); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range nodes {
		data, err := os.ReadFile(o.path("ubuntu@" + n.ip))
		if err != nil {
			t.Fatal(err)
		}
		want := "archive\n"
		for _, file := range o.files(n) {
			want += "fixture-" + file + "\n"
		}
		if string(data) != want {
			t.Fatalf("missing, repeated or cross-node payload for %s", n.name)
		}
	}
}
