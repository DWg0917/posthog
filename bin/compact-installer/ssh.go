package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func (o options) remote(ctx context.Context, n host, script string, stdin *os.File) error {
	script = `set -euo pipefail
umask 077
unset OPENAI_API_KEY
unset COMPOSE_FILE COMPOSE_PROFILES COMPOSE_PROJECT_NAME COMPOSE_ENV_FILES DOCKER_CONTEXT DOCKER_HOST
export COMPOSE_DISABLE_ENV_FILE=1
export DOCKER_HOST=unix:///var/run/docker.sock
` + script
	ssh := exec.CommandContext(ctx, "ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ForwardAgent=no", "-o", "ConnectTimeout=12", "-o", "ServerAliveInterval=20", "-o", "ServerAliveCountMax=3", "--", o.user+"@"+n.ip, "bash -c '"+strings.ReplaceAll(script, "'", "'\\''")+"'")
	if stdin != nil {
		ssh.Stdin = stdin
	}
	return ssh.Run()
}

func (o options) inspect(n host, sha string, resume bool) string {
	script := `test "$(uname -s)" = Linux
command -v python3 tar ip sha256sum
ip -4 -o addr show | awk '{print $4}' | cut -d/ -f1 | grep -Fx ` + n.ip + `
docker compose version
docker info
`
	if resume {
		return script + o.guard(sha)
	}
	script += `containers=$(docker ps -aq)
volumes=$(docker volume ls -q)
test -z "$containers$volumes"
test ! -e ` + o.repo + `
test ! -e ` + o.state + "\n"
	if n.disk != "" {
		script += "mountpoint -q " + n.disk + "\ntest -w " + n.disk + "\nentries=$(find " + n.disk + " -mindepth 1 -maxdepth 1 ! -name lost+found -print -quit)\ntest -z \"$entries\"\n"
	}
	return script
}

func (o options) send(ctx context.Context, n host, path, script string) error {
	h, err := digest(path)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	tmp := o.path(".transfer")
	return o.remote(ctx, n, "cd "+o.state+"\ntest ! -L "+tmp+"\ncat > "+tmp+"\necho '"+h+"  "+tmp+"' | sha256sum -c -\n"+script+"\nrm -f "+tmp, f)
}

func (o options) distribute(ctx context.Context, nodes []host, sha, commit string) error {
	var err error
	var todo []host
	for _, n := range nodes {
		fmt.Println("Checking SSH and storage", n.name, n.ip)
		marker := o.path("sent-" + n.name)
		resume := exists(marker)
		if resume {
			if err = pin(marker, sha, false); err != nil {
				return err
			}
		} else {
			todo = append(todo, n)
		}
		if err = o.remote(ctx, n, o.inspect(n, sha, resume), nil); err != nil {
			return fmt.Errorf("%s requires a verified SSH host, a local Docker daemon, empty dedicated storage and unused paths for new installs: %w", n.name, err)
		}
	}
	if len(todo) == 0 {
		return nil
	}
	archive, err := os.CreateTemp(o.state, "source-*.tar.gz")
	if err != nil {
		return err
	}
	defer os.Remove(archive.Name())
	cmd := exec.CommandContext(ctx, "git", "archive", "--format=tar.gz", commit)
	cmd.Stdout = archive
	err = cmd.Run()
	archive.Close()
	if err != nil {
		return err
	}
	for _, n := range todo {
		fmt.Println("Sending release", n.name)
		if err = o.stage(ctx, n, sha, archive.Name()); err != nil {
			return fmt.Errorf("%s transfer failed. Inspect the two new directories before retrying: %w", n.name, err)
		}
		if err = pin(o.path("sent-"+n.name), sha, true); err != nil {
			return err
		}
	}
	return nil
}

func (o options) files(n host) []string {
	files := []string{"release-1/" + manifest, "release-1/" + n.name + ".json"}
	if strings.HasPrefix(n.name, "app-") {
		files = append(files, geo)
		if exists(o.path("share/GeoLite2-City.json")) {
			files = append(files, "share/GeoLite2-City.json")
		}
	}
	return files
}

func (o options) stage(ctx context.Context, n host, sha, archive string) error {
	init := "mkdir -p " + filepath.Dir(o.state) + " " + filepath.Dir(o.repo) + "\nmkdir " + o.state + " " + o.repo + "\ncd " + o.state + "\nmkdir release-1 share\necho " + sha + " > owner"
	if err := o.remote(ctx, n, init, nil); err != nil {
		return err
	}
	if err := o.send(ctx, n, archive, "umask 022\ntar -xzf .transfer --no-same-owner -C "+o.repo); err != nil {
		return err
	}
	for _, file := range o.files(n) {
		mode := "0600"
		if strings.HasPrefix(file, "share/") {
			mode = "0644"
		}
		if err := o.send(ctx, n, o.path(file), "install -m "+mode+" .transfer "+file); err != nil {
			return err
		}
	}
	return nil
}
