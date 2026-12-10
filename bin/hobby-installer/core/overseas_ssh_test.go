package core

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestOverseasArchiveKeepsClickHouseCredentialsOffKafkaHost(t *testing.T) {
	source := t.TempDir()
	t.Chdir(source)
	for _, name := range []string{
		"topology.json", "clickhouse.env", "tls/ca.crt", "tls/server.crt", "tls/server.key",
		"tools/overseas_deploy/render.py", "tools/overseas_deploy/install-host.sh",
		"docker/clickhouse/config.xml", "docker/clickhouse/users.xml",
		"docker/clickhouse/config.d/default.xml", "docker/clickhouse/config.d/ssl.xml",
		"docker/clickhouse/users.d/hobby-passwords.xml", "docker/clickhouse/docker-entrypoint-initdb.d/example",
		"posthog/idl/example", "posthog/user_scripts/example",
	} {
		if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, role := range []string{"kafka", "clickhouse"} {
		t.Run(role, func(t *testing.T) {
			archive, err := createOverseasArchive(t.TempDir(), role, "topology.json", "clickhouse.env", "tls")
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			gzipReader, err := gzip.NewReader(archive)
			if err != nil {
				t.Fatal(err)
			}
			defer gzipReader.Close()
			tarReader := tar.NewReader(gzipReader)
			seen := make(map[string]bool)
			for {
				header, err := tarReader.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				seen[filepath.Clean(header.Name)] = true
			}
			if !seen["topology.json"] || !seen["tools/overseas_deploy/install-host.sh"] {
				t.Fatalf("missing common files: %v", seen)
			}
			for _, name := range []string{"clickhouse.env", "tls/server.key", "docker/clickhouse/config.xml"} {
				if seen[name] != (role == "clickhouse") {
					t.Errorf("%s archive contains %s: %t", role, name, seen[name])
				}
			}
		})
	}
}
