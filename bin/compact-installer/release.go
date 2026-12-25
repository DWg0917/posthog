package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

func private(path string, dir bool) error {
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || !(dir && st.IsDir() || !dir && st.Mode().IsRegular()) {
		return fmt.Errorf("use a private, owned %s at %s", map[bool]string{true: "directory (0700)", false: "file (0600)"}[dir], path)
	}
	return nil
}

func digest(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func exists(path string) bool { _, err := os.Lstat(path); return !errors.Is(err, os.ErrNotExist) }

func pin(path, value string, create bool) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && create {
		f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return e
		}
		defer f.Close()
		if _, e = io.WriteString(f, value); e != nil {
			return e
		}
		return f.Sync()
	}
	if err != nil {
		return err
	}
	if string(data) != value {
		return fmt.Errorf("different release at %s. Restore the original inputs before resuming", path)
	}
	return nil
}

func (o options) release(ctx context.Context, mode string, raw []byte, nodes []host) (string, error) {
	dir := o.path("release-1")
	inputs := o.path("install.inputs")
	fresh := !exists(inputs)
	if fresh && (mode == "status" || exists(dir) || exists(o.path("endpoints.json")) || exists(o.path("app.env")) || exists(o.path("install.sha256"))) {
		return "", errors.New("use an unused state directory for a new cluster or restore the original installer state")
	}
	hashes := []string{}
	for _, file := range []string{geo, "share/GeoLite2-City.json", "ai.json"} {
		path := o.path(file)
		if file == "ai.json" {
			if !o.ai {
				continue
			}
			if err := private(path, false); err != nil {
				return "", err
			}
		} else if file != geo && !exists(path) {
			continue
		}
		st, err := os.Lstat(path)
		if err != nil {
			return "", err
		}
		if !st.Mode().IsRegular() {
			return "", fmt.Errorf("expected a regular file at %s", path)
		}
		h, err := digest(path)
		if err != nil {
			return "", err
		}
		hashes = append(hashes, h)
	}
	rev, err := exec.CommandContext(ctx, "git", "rev-parse", "--verify", "HEAD").Output()
	if err != nil {
		return "", err
	}
	serialized, err := json.Marshal([]any{string(raw), o.domain, o.proxy, o.ingress, o.user, o.processors, o.ai, o.repo, o.state, hashes, string(rev)})
	if err != nil {
		return "", err
	}
	key := fmt.Sprintf("%x", sha256.Sum256(serialized))
	if err := pin(inputs, key, fresh); err != nil {
		return "", err
	}
	if !exists(dir) {
		if mode == "status" || exists(o.path("install.sha256")) {
			return "", errors.New("release missing. Restore the original release from backup")
		}
		if err := o.prepare(ctx, dir); err != nil {
			if fresh && !exists(o.path("endpoints.json")) {
				os.Remove(inputs)
			}
			return "", err
		}
	}
	if err := private(dir, true); err != nil {
		return "", err
	}
	path := filepath.Join(dir, manifest)
	if err := private(path, false); err != nil {
		return "", err
	}
	sha, err := digest(path)
	if err != nil {
		return "", err
	}
	if err = pin(o.path("install.sha256"), sha, mode != "status"); err != nil {
		return "", err
	}
	var meta struct {
		Repository string
		Nodes      map[string]struct{ Address, SHA256 string }
	}
	buf, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if json.Unmarshal(buf, &meta) != nil || meta.Repository != o.repo || len(meta.Nodes) != len(nodes) {
		return "", errors.New("invalid release manifest")
	}
	for _, n := range nodes {
		path = filepath.Join(dir, n.name+".json")
		if err = private(path, false); err != nil {
			return "", err
		}
		h, e := digest(path)
		entry := meta.Nodes[n.name]
		if e != nil || entry.Address != n.ip || entry.SHA256 != h {
			return "", fmt.Errorf("manifest mismatch for %s", n.name)
		}
	}
	return sha, nil
}

func (o options) prepare(ctx context.Context, dir string) error {
	fmt.Println("Preparing private Compose files")
	endpoints, env, cluster := o.path("endpoints.json"), o.path("app.env"), o.path("cluster.json")
	if !exists(endpoints) {
		if exists(env) {
			return errors.New("restore missing endpoints.json before retrying")
		}
		args := []string{"init-config", "--cluster", cluster, "--domain", o.domain, "--output", endpoints}
		if o.proxy != "" {
			args = append(args, "--trusted-proxy-cidr", o.proxy)
		}
		if err := exec.CommandContext(ctx, renderer, args...).Run(); err != nil {
			return fmt.Errorf("init-config failed. Check domain and proxy CIDR: %w", err)
		}
	}
	if err := private(endpoints, false); err != nil {
		return err
	}
	if !exists(env) {
		data, err := os.ReadFile(endpoints)
		if err != nil {
			return err
		}
		var config map[string]json.RawMessage
		if err = json.Unmarshal(data, &config); err != nil || config == nil {
			return errors.New("invalid endpoints.json")
		}
		config["analytics_worker_discovery"] = json.RawMessage(`"docker-dns"`)
		data, err = json.MarshalIndent(config, "", "  ")
		if err != nil {
			return err
		}
		tmp, err := os.CreateTemp(o.state, ".endpoints-*")
		if err != nil {
			return err
		}
		defer os.Remove(tmp.Name())
		if _, err = tmp.Write(data); err != nil {
			tmp.Close()
			return err
		}
		if err = tmp.Close(); err != nil {
			return err
		}
		if err = os.Rename(tmp.Name(), endpoints); err != nil {
			return err
		}
		if err = exec.CommandContext(ctx, renderer, "init-env", "--endpoints", endpoints, "--output", env).Run(); err != nil {
			return fmt.Errorf("init-env failed: %w", err)
		}
	}
	tmp, err := os.MkdirTemp(o.state, ".prepare-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	staged := filepath.Join(tmp, "release")
	args := []string{"-B", "-m", "tools.self_managed_deploy.config_release", "prepare", "--cluster", cluster, "--endpoints", endpoints, "--env-file", env, "--ingress", o.ingress, "--geoip-directory", o.path("share"), "--directory", staged}
	if o.ai {
		args = append(args, "--ai-config", o.path("ai.json"))
	}
	if err = exec.CommandContext(ctx, "python3", args...).Run(); err != nil {
		return fmt.Errorf("prepare failed. Check Docker Compose, GeoIP, AI settings and build paths: %w", err)
	}
	return os.Rename(staged, dir)
}
