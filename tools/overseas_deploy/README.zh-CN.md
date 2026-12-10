# 海外 PostHog 三机部署说明

这套流程用于新建一套 PostHog。Kafka 和 ClickHouse 从空数据目录启动，旧环境的数据、消费位点和项目配置不在此流程中迁移。三台 Linux 机器使用同一份 PostHog 代码，均需安装 Python 3、Docker Engine 和 Docker Compose v2。以下命令均从仓库根目录执行。

## 推荐方式：从应用机一键部署

仅在应用机（主控机）克隆本分支并编译安装器。Kafka 与 ClickHouse 机只需让应用机能通过内网 SSH 访问，并提前挂载数据盘。默认挂载点为 Kafka 的 `/srv/redpanda` 和 ClickHouse 的 `/srv/ch-a`、`/srv/ch-b`。两台数据机可使用 root 或具备 sudo 权限的用户。应用机上提前装好 Python 3 和 OpenSSH。

在应用机上直接下载安装 Go，运行 `go version` 确认版本为 1.25.5 或更高。可使用发行版的软件源或 [Go 官方安装包](https://go.dev/doc/install)。

```sh
cd ~/posthog-installer-source/bin/hobby-installer
go mod download
go build -o "$HOME/posthog-hobby-installer-custom" .

cd ~/posthog-installer-source
sudo "$HOME/posthog-hobby-installer-custom" --custom --overseas
```

安装器先收集 PostHog 域名和镜像等配置，再询问三台机器的内网 IP，以及 Kafka 机和 ClickHouse 机的 SSH 用户。输入私钥的绝对路径，或留空让 OpenSSH 使用默认密钥、SSH agent 或提示输入密码。第一次连接，请核对 SSH 主机指纹。如使用非 root 用户，OpenSSH 连接后还可能出现远端 sudo 密码提示。使用 SSH agent 时，可把上面的 `sudo` 改为 `sudo --preserve-env=SSH_AUTH_SOCK`。

安装器通过 SSH 把所需文件传到对应数据机，生成证书和 Compose，拉取基础镜像，依次启动 Kafka 和 ClickHouse，最后在应用机完成构建或拉取镜像、迁移并启动应用。应用、Node 和 Feature Flags 镜像默认从当前代码构建，也可以在向导里填写从同一份代码构建的固定镜像。Docker Hub 登录可选。ClickHouse 的密码和 TLS 私钥只发给 ClickHouse 机。

如果挂载点或资源参数不同，可先复制并修改 [拓扑样例](./topology.example.json)，再加 `--topology /absolute/path/topology.json`。应用机的私有部署状态在 `.posthog-overseas/`。部署中断后可重跑同一命令，已有应用凭据会复用。两台数据机的部署状态位于 `/opt/posthog-overseas/`。运行自动方式时无需手工复制配置，以下手动步骤可供排查使用。

Kafka 只有系统盘时，可在功能验证用的拓扑 JSON 中设置 `"kafka_allow_system_disk": true`，并将 `kafka_data_dir` 设为 `/var/lib/posthog-overseas/redpanda`。安装器会创建这个专用目录。该选项只会放宽 Kafka 路径要求，ClickHouse 仍需两块独立挂载的数据盘。

可用 `--domain posthog.example.com` 在向导里预填上报域名。Temporal UI 域名留空即可关闭其公网入口。

## 机器与网络

| 机器 | 内网 IP 示例 | 服务 |
| --- | --- | --- |
| 应用机 | `10.20.0.10` | Caddy、Capture、Web、各 worker、PostgreSQL、Redis、Temporal、对象存储 |
| Kafka 机 | `10.20.0.11` | 单 Redpanda broker，通过 Kafka 协议提供消息服务 |
| ClickHouse 机 | `10.20.0.12` | 2 分片 × 2 副本，共 4 个 ClickHouse 容器，以及内网查询代理 |

ZooKeeper 在三台机器各运行一个成员。每台机器有自己的 Compose bridge。**同机**容器用服务名和容器端口互访，**跨机器**则用目标宿主机的 VPC 内网 IP 和发布端口。例如应用机的 Capture 连 `10.20.0.11:9092`，而 ClickHouse 机上的副本之间可通过 `ch-s1-r1:9440` 等本机服务名连接。

你们的采集程序继续自行收集和组批，通过现有格式向应用机公网域名发送 `POST /batch`。Caddy 在应用机内把请求转发给 Capture，后续 Kafka 和 ClickHouse 流量走 VPC 内网。

## 一、准备配置

### 1. 填写拓扑和域名

在三台机器分别复制 [拓扑样例](./topology.example.json) 到仓库根目录的 `topology.json`，填入相同的部署参数。以下字段尤其需要修改：

| 配置项 | 填写内容 |
| --- | --- |
| `app_ip`、`kafka_ip`、`clickhouse_ip` | 三台宿主机各自的 VPC 内网 IP |
| `app_public_bind_ip` | 应用机 Caddy 在宿主机上的监听 IP。云公网 IP 经 NAT 映射到宿主机时，可保留 `0.0.0.0` 并用安全组限制访问 |
| `clickhouse_query_host` | 应用查询 ClickHouse 使用的私有域名，例如 `ch-query.internal` |
| `clickhouse_instance_domain` | 四个 ClickHouse 实例域名的后缀，例如 `internal` |
| `clickhouse_disk_a`、`clickhouse_disk_b`、`kafka_data_dir` | 各自宿主机上的数据盘挂载路径 |
| `clickhouse_memory_bytes`、`kafka_cores`、`kafka_memory`、`kafka_retention_ms` | 每个 ClickHouse 实例的容器内存上限，以及 Redpanda 的 CPU、内存和消息保留时间。样例值用于起步配置 |

应用公网域名填在 `app.env` 的 `DOMAIN` 中。生成的 Compose 会把 `clickhouse_query_host` 和四个 ClickHouse 实例的私有域名写入应用容器的 `extra_hosts`，指向 ClickHouse 宿主机的内网 IP。域名后缀使用 `clickhouse_instance_domain`。

### 2. 挂载数据盘

在 ClickHouse 机挂载两块独立数据盘，并按下表建立目录。目录名应保持一致，父目录可通过拓扑配置调整。为 ClickHouse 容器用户授予这些目录的写权限。

| 磁盘 | 默认挂载路径 | 创建的子目录 |
| --- | --- | --- |
| A 盘 | `/srv/ch-a` | `s1-r1`、`s2-r2` |
| B 盘 | `/srv/ch-b` | `s1-r2`、`s2-r1` |

每块盘都保存两个分片各一份数据。规划容量时，每块盘至少按全量数据一份计算，再预留合并、索引和恢复空间。Kafka 机默认也要挂载数据盘，并让 Redpanda 容器能写入 `kafka_data_dir`。仅做功能测试时可选择前面的显式系统盘模式。

### 3. 准备证书、环境文件和镜像

- **应用机**：准备 Hobby 的 `app.env`，按现有配置方式填写应用密钥、数据库、Redis、对象存储及 ClickHouse 凭据。设置来自同一代码版本的固定 `POSTHOG_APP_IMAGE`、`POSTHOG_NODE_IMAGE` 和 `POSTHOG_FEATURE_FLAGS_IMAGE`。准备 Hobby 所需的 PostgreSQL 证书和 GeoIP 文件。
- **应用机和 ClickHouse 机**：在 `clickhouse_certificate_dir` 放入同一份 `ca.crt`。ClickHouse 机另放 `server.crt` 和 `server.key`，私钥须可被 ClickHouse 容器用户读取。证书的 SAN 要覆盖查询域名、四个实例的完整私有域名，以及四个 Compose 短服务名。
- **ClickHouse 机**：准备 `clickhouse.env`，填写 `CLICKHOUSE_APP_PASSWORD`、`CLICKHOUSE_API_PASSWORD`、`CLICKHOUSE_DICT_READER_PASSWORD` 和 `CLICKHOUSE_DEFAULT_PASSWORD`，与应用机生成配置时使用的值一致。限制环境文件和生成的 `app.json` 的读取权限。

### 4. 放行端口

| 来源 | 目标 | TCP 端口 |
| --- | --- | --- |
| 上报程序、访问者 | 应用机 Caddy | `80`、`443` |
| 应用机、ClickHouse 机 | Kafka 机 | `9092` |
| 应用机 | ClickHouse 机 | 查询 `8443`、`9440`；逐实例迁移 `19441` 至 `19444` |
| 三台机器之间 | ZooKeeper 成员 | `2181`、`2888`、`3888` |
| 应用机（启用 Kafka UI 且使用 Schema Registry 时） | Kafka 机 | `8081` |

Kafka、ClickHouse 和 ZooKeeper 端口通过宿主机防火墙或 VPC 安全组限制为上述内网来源。

## 二、按顺序部署

生成文件包含本机的绝对路径，分别在各自机器上执行生成命令。

### 步骤 1：在应用机生成配置，启动第一个 ZooKeeper 成员并构建镜像

```sh
python3 tools/overseas_deploy/render.py app \
  --topology ./topology.json \
  --env-file ./app.env \
  --component-tag "$(git rev-parse --short=12 HEAD)" \
  --output ./overseas-runtime

docker compose -f overseas-runtime/app.json config --quiet
docker compose -f overseas-runtime/app.json up -d zookeeper
docker compose -f overseas-runtime/app.json build
```

`--component-tag` 用于标识本地构建的 Rust、Livestream 和 SQLx 迁移镜像。此时先启动协调服务，完整应用栈在步骤 4 启动。

### 步骤 2：在 Kafka 机启动 Redpanda 和第二个 ZooKeeper 成员

```sh
python3 tools/overseas_deploy/render.py kafka \
  --topology ./topology.json --output ./overseas-runtime

docker compose -f overseas-runtime/kafka.json config --quiet
docker compose -f overseas-runtime/kafka.json up -d --wait
```

### 步骤 3：在 ClickHouse 机检查挂载，启动四个实例和第三个 ZooKeeper 成员

```sh
python3 tools/overseas_deploy/render.py clickhouse \
  --topology ./topology.json --output ./overseas-runtime

python3 tools/overseas_deploy/render.py check-disks --topology ./topology.json

docker compose --env-file ./clickhouse.env -f overseas-runtime/clickhouse.json config --quiet
docker compose --env-file ./clickhouse.env -f overseas-runtime/clickhouse.json up -d --wait
```

`check-disks` 报错时，先修正挂载点和子目录再继续。可用同一条 Compose 命令加 `ps` 查看四个 ClickHouse 实例的健康状态。

### 步骤 4：回到应用机，启动应用和初始化任务

```sh
docker compose -f overseas-runtime/app.json up -d
docker compose -f overseas-runtime/app.json ps -a
docker compose -f overseas-runtime/app.json logs kafka-init migrate-cyclotron migrate
```

应用启动前会等待 Kafka topic 创建和 Cyclotron 迁移，再按 PostgreSQL、ClickHouse、异步迁移的顺序执行 PostHog 迁移。ClickHouse 迁移会先确认四个实例都可达。初始化任务正常完成后退出，应用容器继续运行。若要启动可选的 Hobby 服务，在 `docker compose` 命令中传入对应的 `--profile`。

## 三、验收

1. 使用你们现有的上报程序，向专用测试项目发送一小批 `POST /batch` 事件。使用足够多的 `distinct_id` 覆盖两个分片，并为事件设置可追踪的唯一 ID。HTTP 返回成功后，再通过 PostHog 查询确认事件查得到，两个分片都有数据，且查询结果中每个事件 ID 只出现一次。
2. 在隔离环境分别演练停一个 ClickHouse 容器，以及停一块盘对应的两个容器。确认两个分片仍可查询。重启后查看副本延迟、复制队列和 Distributed 写入队列是否恢复。
3. 按实际峰值写入量和预计恢复时间设置 `kafka_retention_ms`，观察 Kafka 消费积压、两块 ClickHouse 数据盘的 I/O 和查询延迟。Kafka 机或 ClickHouse 机整机故障时，其上服务会中断。
4. 拓扑或环境文件有改动后，在对应主机重新生成配置。Hobby 的 `bin/scale_hobby_consumers.py` 假定 Kafka 和 ClickHouse 都在应用机上，三机部署应通过自己的拓扑配置和验收流程调整。

当前仓库验证覆盖配置生成和语法检查。生产流量切入前，在隔离环境完成三台机器的启动、真实 `/batch` 链路和故障演练。
