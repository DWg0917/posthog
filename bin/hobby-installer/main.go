package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/posthog/posthog/bin/hobby-installer/ci"
	"github.com/posthog/posthog/bin/hobby-installer/core"
	"github.com/posthog/posthog/bin/hobby-installer/tui"
)

type config struct {
	ciMode   bool
	custom   bool
	overseas bool
	topology string
	version  string
	domain   string
}

func parseArgs() config {
	ciFlag := flag.Bool("ci", false, "Run in non-interactive CI mode")
	custom := flag.Bool("custom", false, "Run the interactive custom deployment wizard")
	overseas := flag.Bool("overseas", false, "With --custom, deploy to three hosts over SSH")
	topology := flag.String("topology", "", "Optional topology JSON for --custom --overseas")
	version := flag.String("version", "latest", "PostHog version to install")
	domain := flag.String("domain", "", "Domain where PostHog will be accessible")
	flag.Parse()

	return config{
		ciMode:   *ciFlag || isCIEnvironment(),
		custom:   *custom,
		overseas: *overseas,
		topology: *topology,
		version:  *version,
		domain:   *domain,
	}
}

func isCIEnvironment() bool {
	ciEnvVars := []string{"CI", "GITHUB_ACTIONS", "GITLAB_CI", "JENKINS_URL", "CIRCLECI", "TRAVIS"}
	for _, v := range ciEnvVars {
		if os.Getenv(v) != "" {
			return true
		}
	}
	return false
}

func runCI(cfg config) error {
	domain := cfg.domain
	if domain == "" {
		domain = core.GetExistingDomain()
	}
	if domain == "" {
		return fmt.Errorf("--domain is required in CI mode (or set DOMAIN in .env)")
	}

	return ci.Run(ci.Config{
		Version: cfg.version,
		Domain:  domain,
	})
}

func runTUI() error {
	return tui.Run()
}

func main() {
	defer core.CloseTelemetry()
	if err := core.InitLogFile(); err != nil {
		fmt.Fprintf(os.Stderr, "Warning: could not create log file: %v\n", err)
	}
	defer core.CloseLogFile()

	cfg := parseArgs()

	var err error
	if cfg.overseas && cfg.custom {
		err = tui.RunOverseas(cfg.topology, cfg.domain)
	} else if cfg.overseas || cfg.topology != "" {
		err = fmt.Errorf("use --custom --overseas for a three-host deployment")
	} else if cfg.custom {
		err = tui.RunCustom()
	} else if cfg.ciMode {
		err = runCI(cfg)
	} else {
		err = runTUI()
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
