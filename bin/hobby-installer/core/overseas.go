package core

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const overseasDir = ".posthog-overseas"
const overseasTool = "tools/overseas_deploy"

var hostUserPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.-]*$`)

type overseasHost struct {
	role, address, user, key string
}

type overseasTopology struct {
	AppIP          string `json:"app_ip"`
	KafkaIP        string `json:"kafka_ip"`
	ClickHouseIP   string `json:"clickhouse_ip"`
	QueryHost      string `json:"clickhouse_query_host"`
	InstanceDomain string `json:"clickhouse_instance_domain"`
}

var clickHouseSecretKeys = []string{
	"CLICKHOUSE_DEFAULT_PASSWORD", "CLICKHOUSE_APP_PASSWORD", "CLICKHOUSE_API_PASSWORD", "CLICKHOUSE_DICT_READER_PASSWORD",
}

func OverseasImages() ([3]string, error) {
	var result [3]string
	tag, err := overseasTag()
	if err != nil {
		return result, err
	}
	return [3]string{
		"posthog-overseas/app:" + tag, "posthog-overseas/node:" + tag, "posthog-overseas/feature-flags:" + tag,
	}, nil
}

func overseasTag() (string, error) {
	tag, err := RunCommand("git", "rev-parse", "--short=12", "HEAD")
	return strings.TrimSpace(tag), err
}

func OverseasConfigExists() bool {
	return FileExists(filepath.Join(overseasDir, ".env"))
}

func RunOverseasDeployment(config CustomDeployConfig, topologyFile string) error {
	if err := ensureCustomDocker(); err != nil {
		return err
	}
	if _, err := RunCommand("docker", "compose", "version"); err != nil {
		return fmt.Errorf("Docker Compose v2 is required: %w", err)
	}
	if err := os.MkdirAll(overseasDir, 0700); err != nil {
		return err
	}
	if err := os.Chmod(overseasDir, 0700); err != nil {
		return err
	}
	topologyPath, topology, hosts, err := readOverseasInputs(topologyFile)
	if err != nil {
		return err
	}
	tag, err := overseasTag()
	if err != nil {
		return err
	}
	if config.DockerHubUsername != "" || config.DockerHubToken != "" {
		if config.DockerHubUsername == "" || config.DockerHubToken == "" {
			return fmt.Errorf("Docker Hub login requires both a username and a token")
		}
		if err := customDockerLogin(config); err != nil {
			return err
		}
	}
	envFile := filepath.Join(overseasDir, ".env")
	if !OverseasConfigExists() {
		caddyHash, kafkaHash := "", ""
		if config.TemporalDomain != "" {
			if len(config.CaddyPassword) < 20 {
				return fmt.Errorf("Temporal UI requires a password of at least 20 characters")
			}
			caddyHash, err = hashCaddyPassword(config.CaddyPassword)
			if err != nil {
				return err
			}
		}
		if config.KafkaDomain != "" {
			kafkaHash, err = hashCaddyPassword(config.KafkaPassword)
			if err != nil {
				return err
			}
		}
		if !FileExists("share/database-certs/postgres/server.crt") {
			if err := createDatabaseCertificates(config.Domain); err != nil {
				return err
			}
		}
		if err := writeCustomDeploymentFilesAt(config, caddyHash, kafkaHash, overseasDir); err != nil {
			return err
		}
	}
	tlsDir := filepath.Join(overseasDir, "tls")
	if err := prepareOverseasTLS(tlsDir, topology); err != nil {
		return err
	}
	clickHouseEnv, err := writeClickHouseEnv(envFile)
	if err != nil {
		return err
	}
	runtime := filepath.Join(overseasDir, "runtime")
	if err := overseasCommand(
		"python3", filepath.Join(overseasTool, "render.py"), "app",
		"--topology", topologyPath, "--env-file", envFile, "--component-tag", tag, "--output", runtime,
	); err != nil {
		return err
	}
	app := []string{"compose", "--env-file", envFile, "-f", filepath.Join(runtime, "app.json")}
	if err := overseasCommand("docker", append(app, "config", "--quiet")...); err != nil {
		return err
	}
	if err := overseasCommand("docker", append(app, "up", "-d", "zookeeper")...); err != nil {
		return err
	}
	for _, host := range hosts {
		if err := deployOverSSH(host, topologyPath, clickHouseEnv, tlsDir); err != nil {
			return fmt.Errorf("deploy %s host %s: %w", host.role, host.address, err)
		}
	}
	if err := overseasCommand("docker", append(app, "pull", "--ignore-buildable")...); err != nil {
		return err
	}
	activeServices, err := RunCommand("docker", append(app, "config", "--services")...)
	if err != nil {
		return err
	}
	buildTargets, err := overseasBuildTargets(filepath.Join(runtime, "app.json"), strings.Fields(activeServices))
	if err != nil {
		return err
	}
	if len(buildTargets) > 0 {
		if err := overseasCommand("docker", append(append(app, "build"), buildTargets...)...); err != nil {
			return err
		}
	}
	if !GeoIPExists() {
		image, err := readEnvField(envFile, "POSTHOG_APP_IMAGE")
		if err != nil {
			return err
		}
		if err := copyOverseasGeoIP(image); err != nil {
			return err
		}
	}
	return overseasCommand("docker", append(app, "up", "-d", "--no-build")...)
}

func overseasBuildTargets(path string, activeServices []string) ([]string, error) {
	var compose struct {
		Services map[string]struct {
			Image string    `json:"image"`
			Build *struct{} `json:"build"`
		} `json:"services"`
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &compose); err != nil {
		return nil, fmt.Errorf("read build services from rendered Compose file: %w", err)
	}
	images := make(map[string]bool)
	var targets []string
	for _, name := range activeServices {
		service := compose.Services[name]
		if service.Build == nil || images[service.Image] {
			continue
		}
		if service.Image != "" {
			images[service.Image] = true
		}
		targets = append(targets, name)
	}
	return targets, nil
}

func readOverseasInputs(topologyFile string) (string, overseasTopology, []overseasHost, error) {
	reader := bufio.NewReader(os.Stdin)
	path := filepath.Join(overseasDir, "topology.json")
	var document map[string]any
	if topologyFile == "" {
		topologyFile = path
		if !FileExists(path) {
			topologyFile = filepath.Join(overseasTool, "topology.example.json")
		}
	}
	data, err := os.ReadFile(topologyFile)
	if err != nil {
		return "", overseasTopology{}, nil, err
	}
	if err := json.Unmarshal(data, &document); err != nil {
		return "", overseasTopology{}, nil, err
	}
	if document == nil {
		return "", overseasTopology{}, nil, fmt.Errorf("topology must contain a JSON object")
	}
	if topologyFile == filepath.Join(overseasTool, "topology.example.json") {
		for _, field := range []struct{ key, prompt string }{
			{"app_ip", "应用机内网 IP"}, {"kafka_ip", "Kafka 机内网 IP"}, {"clickhouse_ip", "ClickHouse 机内网 IP"},
		} {
			value, err := overseasPrompt(reader, field.prompt, "")
			if err != nil {
				return "", overseasTopology{}, nil, err
			}
			document[field.key] = value
		}
	}
	certificates, err := filepath.Abs(filepath.Join(overseasDir, "tls"))
	if err != nil {
		return "", overseasTopology{}, nil, err
	}
	document["clickhouse_certificate_dir"] = certificates
	out, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return "", overseasTopology{}, nil, err
	}
	var topology overseasTopology
	if err := json.Unmarshal(out, &topology); err != nil {
		return "", topology, nil, err
	}
	if err := validateOverseasAddresses(topology); err != nil {
		return "", topology, nil, err
	}
	if err := os.WriteFile(path, out, 0600); err != nil {
		return "", topology, nil, err
	}
	hosts := []overseasHost{{role: "kafka", address: topology.KafkaIP}, {role: "clickhouse", address: topology.ClickHouseIP}}
	for index := range hosts {
		host := &hosts[index]
		host.user, err = overseasPrompt(reader, fmt.Sprintf("%s (%s) SSH 用户", host.role, host.address), "root")
		if err != nil {
			return "", topology, nil, err
		}
		if !hostUserPattern.MatchString(host.user) {
			return "", topology, nil, fmt.Errorf("invalid SSH user for %s", host.role)
		}
		host.key, err = overseasPrompt(reader, "SSH 私钥的绝对路径，留空使用 SSH agent、默认密钥或密码", "")
		if err != nil {
			return "", topology, nil, err
		}
		if host.key != "" && !filepath.IsAbs(host.key) {
			return "", topology, nil, fmt.Errorf("SSH key must be an absolute path")
		}
	}
	return path, topology, hosts, nil
}

func validateOverseasAddresses(topology overseasTopology) error {
	addresses := map[string]bool{}
	for _, raw := range []string{topology.AppIP, topology.KafkaIP, topology.ClickHouseIP} {
		address := net.ParseIP(raw)
		if address == nil || address.To4() == nil || !address.IsPrivate() || addresses[raw] {
			return fmt.Errorf("application, Kafka and ClickHouse must have distinct private IPv4 addresses")
		}
		addresses[raw] = true
	}
	return nil
}

func overseasPrompt(reader *bufio.Reader, label, fallback string) (string, error) {
	if fallback == "" {
		fmt.Printf("%s: ", label)
	} else {
		fmt.Printf("%s [%s]: ", label, fallback)
	}
	answer, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	answer = strings.TrimSpace(answer)
	if answer == "" {
		return fallback, nil
	}
	return answer, nil
}

func overseasCommand(name string, args ...string) error {
	command := exec.Command(name, args...)
	command.Stdin = os.Stdin
	command.Stdout = io.MultiWriter(os.Stdout, GetLogger())
	command.Stderr = io.MultiWriter(os.Stderr, GetLogger())
	if err := command.Run(); err != nil {
		return fmt.Errorf("%s %s: %w", name, args[0], err)
	}
	return nil
}

func readEnvField(path, key string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if left, right, found := strings.Cut(line, "="); found && left == key {
			return strings.Trim(right, "'"), nil
		}
	}
	return "", fmt.Errorf("%s is missing in deployment configuration", key)
}

func writeClickHouseEnv(envFile string) (string, error) {
	var contents strings.Builder
	for _, key := range clickHouseSecretKeys {
		value, err := readEnvField(envFile, key)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&contents, "%s=%s\n", key, quoteComposeEnv(value))
	}
	path := filepath.Join(overseasDir, "clickhouse.env")
	return path, os.WriteFile(path, []byte(contents.String()), 0600)
}

func copyOverseasGeoIP(image string) error {
	id, err := RunCommand("docker", "create", image)
	if err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	defer func() { _, _ = RunCommand("docker", "rm", id) }()
	return overseasCommand("docker", "cp", id+":/code/share/GeoLite2-City.mmdb", mmdbFile)
}

func prepareOverseasTLS(directory string, topology overseasTopology) error {
	caPath := filepath.Join(directory, "ca.crt")
	certPath := filepath.Join(directory, "server.crt")
	keyPath := filepath.Join(directory, "server.key")
	if FileExists(caPath) || FileExists(certPath) || FileExists(keyPath) {
		if !FileExists(caPath) || !FileExists(certPath) || !FileExists(keyPath) {
			return fmt.Errorf("incomplete ClickHouse certificates at %s", directory)
		}
		return nil
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 125))
	if err != nil {
		return err
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "PostHog ClickHouse CA"},
		NotBefore: now.Add(-10 * time.Minute), NotAfter: now.AddDate(5, 0, 0),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		return err
	}
	dns := []string{topology.QueryHost}
	for _, name := range []string{"ch-s1-r1", "ch-s1-r2", "ch-s2-r1", "ch-s2-r2"} {
		dns = append(dns, name, name+"."+topology.InstanceDomain)
	}
	leaf := &x509.Certificate{
		SerialNumber: new(big.Int).Add(serial, big.NewInt(1)), Subject: pkix.Name{CommonName: topology.QueryHost},
		DNSNames: dns, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, ca, &serverKey.PublicKey, caKey)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		return err
	}
	for _, file := range []struct {
		path, kind string
		data       []byte
		mode       os.FileMode
	}{
		{caPath, "CERTIFICATE", caDER, 0644},
		{certPath, "CERTIFICATE", leafDER, 0644},
		{keyPath, "PRIVATE KEY", keyDER, 0600},
	} {
		if err := os.WriteFile(file.path, pem.EncodeToMemory(&pem.Block{Type: file.kind, Bytes: file.data}), file.mode); err != nil {
			return err
		}
	}
	return nil
}
