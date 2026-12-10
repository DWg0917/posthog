package core

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

var remoteStagePattern = regexp.MustCompile(`^/tmp/posthog-install\.[A-Za-z0-9]+$`)

func deployOverSSH(host overseasHost, topologyPath, clickHouseEnv, tlsDir string) error {
	local, err := os.MkdirTemp("", "ph-ssh-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(local)
	socket := filepath.Join(local, "socket")
	target := host.user + "@" + host.address
	connect := []string{"-M", "-S", socket, "-fN", "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=15"}
	if host.key != "" {
		connect = append(connect, "-i", host.key, "-o", "IdentitiesOnly=yes")
	}
	fmt.Printf("\n连接 %s (%s)，请核对 SSH 主机指纹。如有提示，请输入密码或私钥口令。\n", host.role, host.address)
	if err := overseasCommand("ssh", append(connect, target)...); err != nil {
		return err
	}
	defer func() { _ = exec.Command("ssh", "-S", socket, "-O", "exit", target).Run() }()
	remote, err := exec.Command("ssh", "-S", socket, target, "umask 077; mktemp -d /tmp/posthog-install.XXXXXXXX").Output()
	if err != nil {
		return fmt.Errorf("create staging directory over SSH: %w", err)
	}
	stage := strings.TrimSpace(string(remote))
	if !remoteStagePattern.MatchString(stage) {
		return fmt.Errorf("unexpected SSH staging directory")
	}
	defer func() { _ = exec.Command("ssh", "-S", socket, target, "rm -rf -- "+stage).Run() }()

	archive, err := createOverseasArchive(local, host.role, topologyPath, clickHouseEnv, tlsDir)
	if err != nil {
		return err
	}
	defer archive.Close()
	upload := exec.Command("ssh", "-S", socket, target, "umask 077; tar -xzf - -C "+stage)
	upload.Stdin = archive
	upload.Stderr = os.Stderr
	if err := upload.Run(); err != nil {
		return fmt.Errorf("upload deployment files: %w", err)
	}
	script := stage + "/" + overseasTool + "/install-host.sh"
	command := fmt.Sprintf("if [ \"$(id -u)\" = 0 ]; then exec bash %s %s %s; else exec sudo -- bash %s %s %s; fi",
		script, host.role, stage, script, host.role, stage)
	return overseasCommand("ssh", "-tt", "-S", socket, target, command)
}

func createOverseasArchive(work, role, topologyPath, clickHouseEnv, tlsDir string) (*os.File, error) {
	if role != "kafka" && role != "clickhouse" {
		return nil, fmt.Errorf("unknown overseas host role %q", role)
	}
	payload := filepath.Join(work, "payload")
	if err := os.MkdirAll(payload, 0700); err != nil {
		return nil, err
	}
	files := map[string]string{"topology.json": topologyPath}
	sources := []string{
		filepath.Join(overseasTool, "render.py"),
		filepath.Join(overseasTool, "install-host.sh"),
	}
	if role == "clickhouse" {
		files["clickhouse.env"] = clickHouseEnv
		for _, name := range []string{"ca.crt", "server.crt", "server.key"} {
			files[filepath.Join("tls", name)] = filepath.Join(tlsDir, name)
		}
		sources = append(sources, "docker/clickhouse/config.xml", "docker/clickhouse/users.xml",
			"docker/clickhouse/config.d/default.xml", "docker/clickhouse/config.d/ssl.xml",
			"docker/clickhouse/users.d/hobby-passwords.xml", "docker/clickhouse/docker-entrypoint-initdb.d",
			"posthog/idl", "posthog/user_scripts")
	}
	for name, source := range files {
		data, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		path := filepath.Join(payload, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			return nil, err
		}
	}
	path := filepath.Join(work, "deploy.tar.gz")
	args := []string{"-czf", path}
	args = append(args, sources...)
	args = append(args, "-C", payload, ".")
	if err := overseasCommand("tar", args...); err != nil {
		return nil, err
	}
	return os.Open(path)
}
