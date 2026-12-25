package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
)

const renderer = "bin/render-self-managed-compose"
const manifest = "release.manifest.json"
const geo = "share/GeoLite2-City.mmdb"

type options struct {
	state, domain, proxy, user, ingress, repo, retry string
	ai, yes                                          bool
	processors                                       int
}

type cluster struct {
	Layout string            `json:"layout"`
	Apps   map[string]string `json:"app_addresses"`
	Infra  string            `json:"infrastructure_address"`
	Kafka  string            `json:"kafka_address"`
	CH     []string          `json:"clickhouse_addresses"`
	Extra  [][]string        `json:"extra_clickhouse_shards"`
	Roots  map[string]string `json:"storage_roots"`
}

type host struct{ name, ip, disk string }

func (c cluster) hosts() ([]host, error) {
	if c.Layout != "compact" || len(c.Apps) != 2 || len(c.CH) < 1 || len(c.CH) > 2 || len(c.Extra) > 0 {
		return nil, errors.New("use a compact cluster with one ClickHouse shard and five or six hosts")
	}
	nodes := []host{{"app-1", c.Apps["app-1"], ""}, {"app-2", c.Apps["app-2"], ""}, {"infra", c.Infra, c.Roots["infra"]}, {"kafka", c.Kafka, c.Roots["kafka"]}}
	for i, ip := range c.CH {
		nodes = append(nodes, host{fmt.Sprintf("ch-%d", i+1), ip, c.Roots["clickhouse"]})
	}
	seen := map[string]bool{}
	for i, n := range nodes {
		ip, err := netip.ParseAddr(n.ip)
		if err != nil || !ip.Is4() || !ip.IsPrivate() || seen[n.ip] {
			return nil, fmt.Errorf("check the unique private IPv4 address for %s", n.name)
		}
		if i >= 2 && !safePath(n.disk) {
			return nil, fmt.Errorf("check the storage root for %s", n.name)
		}
		seen[n.ip] = true
	}
	return nodes, nil
}

func safePath(path string) bool {
	return filepath.Clean(path) == path && regexp.MustCompile(`^/[-a-zA-Z0-9_.]+(/[-a-zA-Z0-9_.]+)*$`).MatchString(path)
}

func (o options) path(s string) string { return filepath.Join(o.state, s) }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "Stopped:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	var o options
	flags := flag.NewFlagSet("deploy-compact", flag.ContinueOnError)
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "bin/deploy-compact [init|plan|prepare|install|status] [options]\nDefault: plan. Install only on empty dedicated hosts. Run from the repository root.")
		flags.PrintDefaults()
	}
	mode := "plan"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		mode, args = args[0], args[1:]
	}
	flags.StringVar(&o.state, "state", filepath.Join(home, ".config/posthog-compact"), "private directory containing cluster.json and share/GeoLite2-City.mmdb")
	flags.StringVar(&o.domain, "domain", "", "PostHog hostname")
	flags.StringVar(&o.ingress, "ingress", "lb", "lb or lb-source")
	flags.StringVar(&o.proxy, "trusted-proxy-cidr", "", "trusted proxy CIDR for lb")
	flags.StringVar(&o.user, "user", "ubuntu", "SSH user with Docker access")
	flags.IntVar(&o.processors, "processors", 1, "analytics processors per app")
	flags.BoolVar(&o.ai, "ai", false, "use private ai.json in the state directory")
	flags.BoolVar(&o.yes, "yes", false, "install on the requested empty hosts")
	flags.StringVar(&o.retry, "retry", "", "retry a named interrupted initialization after checking its state")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || (mode != "init" && mode != "plan" && mode != "prepare" && mode != "install" && mode != "status") {
		flags.Usage()
		return errors.New("check the command and options")
	}
	if o.ingress != "lb" && o.ingress != "lb-source" {
		return errors.New("use lb or lb-source for compact deployment")
	}
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "COMPOSE_") || key == "OPENAI_API_KEY" {
			os.Unsetenv(key)
		}
	}
	os.Setenv("COMPOSE_DISABLE_ENV_FILE", "1")
	o.repo, err = filepath.EvalSymlinks(".")
	if err != nil {
		return err
	}
	o.repo, err = filepath.Abs(o.repo)
	if err != nil {
		return err
	}
	if !safePath(o.repo) || !safePath(o.state) || strings.HasPrefix(o.state+"/", o.repo+"/") || strings.HasPrefix(o.repo+"/", o.state+"/") {
		return errors.New("use separate absolute paths without spaces for the checkout and state")
	}
	if !regexp.MustCompile(`^[a-z_][a-z0-9_-]*$`).MatchString(o.user) || o.processors < 1 || o.processors > 32 {
		return errors.New("check the SSH user and processor count (1 to 32 per app)")
	}
	if mode == "init" {
		template, err := os.ReadFile("tools/self_managed_deploy/cluster.compact.example.json")
		if err != nil {
			return err
		}
		if err = os.MkdirAll(o.state, 0700); err != nil {
			return err
		}
		if err = private(o.state, true); err != nil {
			return err
		}
		if err = os.MkdirAll(o.path("share"), 0700); err != nil {
			return err
		}
		if exists(o.path("cluster.json")) {
			return errors.New("cluster.json exists. Edit it in place or use a new --state directory")
		}
		if err = pin(o.path("cluster.json"), string(template), true); err != nil {
			return err
		}
		fmt.Println("Edit", o.path("cluster.json"), "and place a readable GeoIP database at", o.path(geo))
		return nil
	}
	raw, err := os.ReadFile(o.path("cluster.json"))
	if err != nil {
		return err
	}
	var c cluster
	if err = json.Unmarshal(raw, &c); err != nil {
		return err
	}
	nodes, err := c.hosts()
	if err != nil {
		return err
	}
	plan := exec.CommandContext(ctx, renderer, "plan", "--cluster", o.path("cluster.json"), "--ingress", o.ingress)
	if mode == "plan" {
		plan.Stdout = os.Stdout
	}
	plan.Stderr = os.Stderr
	if err = plan.Run(); err != nil {
		return fmt.Errorf("check cluster.json and ingress: %w", err)
	}
	if mode == "plan" {
		return nil
	}
	if mode == "install" && !o.yes {
		return errors.New("review plan and add --yes to install on empty hosts")
	}
	if o.domain == "" || (o.ingress == "lb") != (o.proxy != "") {
		return errors.New("set --domain and supply --trusted-proxy-cidr only with lb")
	}
	if err = private(o.state, true); err != nil {
		return err
	}
	real, err := filepath.EvalSymlinks(o.state)
	if err != nil || real != o.state {
		return errors.New("use the physical path to the private directory")
	}
	lock, err := os.Open(o.state)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("another installation holds the state lock")
	}
	var commit string
	if mode == "install" {
		if commit, err = o.source(ctx); err != nil {
			return err
		}
	}
	sha, err := o.release(ctx, mode, raw, nodes)
	if err != nil {
		return err
	}
	fmt.Println("Release SHA-256", sha)
	if mode == "prepare" {
		return nil
	}
	return o.deploy(ctx, nodes, sha, commit, mode == "status")
}
