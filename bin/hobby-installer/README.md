# PostHog Hobby Installer

A TUI (Terminal User Interface) and CI-compatible installer for PostHog self-hosted hobby deployments. Built with Go using [Bubbletea](https://github.com/charmbracelet/bubbletea).

## Features

- **Interactive TUI mode**: Beautiful terminal UI with spinners, colors, and step-by-step progress
- **CI mode**: Non-interactive mode for automated deployments (GitHub Actions, GitLab CI, etc.)
- Version picker (latest, latest-release, or custom tag/commit)
- Domain configuration with validation
- System requirement checks (Docker, memory, disk space, network)
- Step-by-step installation progress
- Health check waiting
- Success/failure screens with troubleshooting tips

## Usage

### Three-host custom deployment

Run `sudo ./hobby-installer --custom --overseas` from the app host's PostHog checkout. The installer deploys the Kafka and ClickHouse hosts over SSH, then starts PostHog on the app host. See the [Chinese deployment guide](../../tools/overseas_deploy/README.zh-CN.md) for disk mounts, network requirements, and the full workflow.

### Optional Kafka UI

Kafka UI is disabled by default. In custom interactive deployment, enter a distinct Kafka UI domain, username, and password to enable it, or leave the domain blank to disable it. Point the domain's DNS A record to the server before deploying. The installer stores a bcrypt password hash and enables the `kafka-ui` profile; it does not store the plaintext password. Keep the password in a secure password manager.

For an existing deployment, configure `KAFKA_UI_DOMAIN`, `KAFKA_UI_USERNAME`, and `KAFKA_UI_PASSWORD_HASH` in the private `.env` file. Use a bcrypt hash produced by `caddy hash-password`, and single-quote the hash in `.env` so Compose preserves its dollar signs.

Add `kafka-ui` to the existing comma-separated `COMPOSE_PROFILES` value, preserving all existing profiles. Then run:

```bash
sudo docker compose --env-file .env -f docker-compose.hobby.yml up -d kafka_ui
sudo docker compose --env-file .env -f docker-compose.hobby.yml up -d --no-deps --force-recreate proxy
```

Open `https://<KAFKA_UI_DOMAIN>` and sign in with the configured username and password. Caddy handles HTTPS and authentication; Kafka UI has no published host port. The UI can modify Kafka data, so restrict access to trusted users. To disable the UI, remove `kafka-ui` from `COMPOSE_PROFILES` and stop the `kafka_ui` service.

### Interactive mode (default)

```bash
./hobby-installer
```

### CI mode

CI mode is automatically enabled when common CI environment variables are detected (`CI`, `GITHUB_ACTIONS`, `GITLAB_CI`, etc.), or can be forced with `--ci`:

```bash
# Explicit CI mode
./hobby-installer --ci --domain posthog.example.com

# With specific version
./hobby-installer --ci --domain posthog.example.com --version latest

# Upgrade (domain read from existing .env)
./hobby-installer --ci
```

**Flags:**

- `--ci` - Force non-interactive CI mode
- `--domain` - Domain where PostHog will be accessible (required in CI mode unless already in `.env`)
- `--version` - PostHog version to install (default: `latest`)

## Building

### Prerequisites

- Go 1.25+

### Build commands

```bash
cd bin/hobby-installer

# Build for development (current arch) and run
make

# Build for specific architecture
make build-darwin
make build-linux

# Build all (development, linux, darwin)
make build-all
```

Output binaries:

- `bin/hobby-installer-linux` - Linux binary
- `bin/hobby-installer-darwin` - macOS binary (gitignored, local testing only)
- `bin/hobby-installer-development` - Development binary for current platform
- `bin/hobby-installer-demo` - Demo binary for testing UI components

### Running locally

```bash
# Build and run development binary
make run

# Or for macOS-specific binary
make build-darwin
../hobby-installer-darwin
```

### Demos

Run isolated demos of specific UI components:

```bash
# Build demo binary only
make build-demo

# Build and run a specific demo
make demo DEMO=checks
```

Available demos:

- `checks` - System requirements check UI

### Other make targets

```bash
make deps         # Download Go dependencies
make clean        # Remove build artifacts
make test         # Run Go tests
make fmt          # Format Go code
make lint         # Run golangci-lint
make help         # Show all available targets
```

## Architecture

```plaintext
bin/hobby-installer/
├── main.go        # Entry point: parses args, delegates to tui/ or ci/
├── core/          # Business logic (checks, install steps, docker, git, env)
├── tui/           # Interactive TUI mode (Bubbletea)
│   └── steps/     # Step views (welcome, version, domain, checks, install, complete)
├── ci/            # Non-interactive CI mode (console output)
├── ui/            # Shared UI components (styles, ASCII art)
└── demo/          # Demo binary for testing UI components
```

Both `tui/` and `ci/` consume the same `core.GetChecks()` and `core.GetInstallSteps()` - the logic is defined once, only the presentation differs.

## Installation flow

1. **Welcome** - Detect Install vs Upgrade mode
2. **Version** - Select PostHog version (latest recommended)
3. **Domain** - Enter domain for TLS certificate (skipped if already in `.env`)
4. **Checks** - Verify system requirements
5. **Install** - Clone repo, generate config, pull images, start Docker stack
6. **Complete** - Success message with URL or troubleshooting tips

Both Hobby installers generate INTERNAL_REQUEST_TOKEN in the server's .env
file and pass the same value to Django and the Rust feature-flags service.
Upgrades keep an existing value and generate one only when the variable is
missing or empty. The legacy bin/deploy-hobby script also restricts .env
permissions to the owner. Keep .env private; never commit the token.

Set POSTHOG_NODE_IMAGE and POSTHOG_FEATURE_FLAGS_IMAGE to full image references
before running either installer to use custom images, including component tags
stored in one Docker Hub repository. When unset, the existing Node and Feature
Flags image locations remain the defaults.

## Production deployment

On an Ubuntu server:

```bash
# Download and run
curl -L https://github.com/PostHog/posthog/releases/download/hobby-latest/posthog-hobby -o posthog-hobby
chmod +x posthog-hobby
./posthog-hobby
```

For CI/automated deployments:

```bash
curl -L https://github.com/PostHog/posthog/releases/download/hobby-latest/posthog-hobby -o posthog-hobby
chmod +x posthog-hobby
./posthog-hobby --ci --domain your-domain.com
```

## Release process

The hobby installer binary is automatically built and released when changes are pushed to `master` in the `bin/hobby-installer/` directory.

The GitHub workflow (`.github/workflows/build-hobby-installer.yml`) does the following:

1. Builds the Linux binary using `make build-linux`
2. Creates a versioned release (e.g., `hobby-20260108-153045`) for history
3. Updates the `hobby-latest` release with the new binary

This means:

- **Stable URL**: `https://github.com/PostHog/posthog/releases/download/hobby-latest/posthog-hobby` always points to the latest build
- **Version history**: All previous builds are available at `https://github.com/PostHog/posthog/releases?q=hobby-&expanded=true`
# Custom single-server deployment

The standard installer remains the upstream Hobby flow. For this repository's
custom PostHog image and AI-provider configuration, start the dedicated wizard
from the repository root:

```bash
cd bin/hobby-installer
sudo go run . --custom
```

The wizard installs Docker/Compose if needed, signs in to Docker Hub, collects
domain, image tags, AI provider/model/key, database credentials, Redis and
object-storage credentials, and Temporal UI Basic Auth credentials. Generated
passwords are masked and can be accepted by pressing Enter. It writes `.env`
and `.env.services.runtime` with mode `0600`, hashes the Temporal UI password
with Caddy, validates Compose, and runs `deploy.sh` while displaying progress.

Create A records for both the PostHog domain and the Temporal UI hostname before
starting. PostgreSQL is published on TCP 5432, and ClickHouse on TCP 8123/9000;
the wizard publishes them on all network interfaces by default. Both database
listeners use TLS with a generated self-signed certificate. PostgreSQL clients
should use `sslmode=require`; ClickHouse clients should use HTTPS/native TLS and
trust the generated certificate (or explicitly allow a self-signed certificate).
Docker Hub credentials are
stored by Docker on the server; use a read-only access token.

The installer expects to run from the checked-out custom branch and refuses to
overwrite an existing `.env`. Existing databases should be backed up before
changing credentials or redeploying.
