# 五机和六机安装

在一台独立的管理机上启动安装器。它通过 SSH 把当前 Git 提交和各节点的配置分发到同一内网内的空机器，按依赖顺序执行 [现有部署工具](../../tools/self_managed_deploy/README.md#deploy-to-five-or-six-dedicated-hosts)。适用范围为单分片、一个或两个 ClickHouse 副本、两台 App、独立 Kafka 和 Infra。Kafka 和 Infra 仍有单机故障风险。

## 准备环境

- 管理机使用 Linux、Git、Python 3.11 或更新版本、OpenSSL、Docker Compose v2 和 OpenSSH。用仓库脚本启动时还需要 Go 1.23 或更新版本。也可以把编译好的安装器放在仓库外，在源码根目录直接运行。
- 安装使用干净且已审阅的 Git 提交。管理机执行 `git archive`，目标机无需 GitHub 权限。检查提交中没有环境密钥和私有数据。在管理机上为源码包预留磁盘空间。
- 使用专用的空 Linux 主机，安装 Bash、Python 3.11+、Docker Engine、Compose v2、iproute2、util-linux、GNU tar 和 coreutils。部署账号需要访问本机 Docker socket、创建目录和构建镜像的权限。新机器上不能已有容器或 Docker 卷。确认能拉取基础镜像、安装构建依赖，磁盘空间足够。
- 用同一个账号通过私网 IP 登录各机器，提前核实 SSH 主机指纹并配置 known_hosts 和密钥。可用 OpenSSH 配置指定端口、IdentityFile 或跳板机。安装器禁止交互式登录和 SSH agent 转发。
- 管理机的源码和私有目录使用独立绝对路径，例如 `/home/ubuntu/posthog` 和 `/home/ubuntu/.config/posthog-compact`。远端将创建相同路径，确保它们不存在，且父目录可信、可写。不要在目标节点上运行控制端。
- 预先挂载独立空数据盘，确保部署账号能在挂载点创建子目录，配置 Docker 启动时依赖这些挂载点。默认使用 `/mnt/infra`、`/mnt/kafka` 和 `/mnt/clickhouse`。安装器不分区、不格式化磁盘。
- 提前准备 VPC、DNS、TLS、CLB 和安全组。只对内网开放数据端口。完成管理员初始化、注册限制和权限测试后再引入外部流量。

## 操作

在源码根目录执行。一个集群使用一个独立的私有目录。用 `--state` 可以为每个命令指定另一个绝对路径。

```bash
bin/deploy-compact init
```

编辑 `~/.config/posthog-compact/cluster.json`，填写内网 IP、客户端网段、数据盘路径。五机只保留一个 ClickHouse 地址。把有效的 GeoLite2-City.mmdb 放入该目录下的 share，文件权限为 0644。可选的同名 JSON 元数据也需要可读。不要将密钥写进 cluster.json。

```bash
bin/deploy-compact plan
```

该命令输出部署规划，包含防火墙规则及 CLB 路由。核实 CLB 转发模式。如果代理设置转发头，使用真实的可信代理网段替换下方示例。如果 CLB 保留客户端源地址，改用 `--ingress lb-source`，省略 `--trusted-proxy-cidr`，并用相同模式重新预览。

```bash
opts=(--domain posthog.example.com --trusted-proxy-cidr 10.20.0.30/32 --user ubuntu --processors 2)
bin/deploy-compact install "${opts[@]}" --yes
bin/deploy-compact status "${opts[@]}"
```

`--processors` 是每台 App 的处理器总数，默认 1，启用 Docker DNS 发现。要启用 AI，在首次生成配置前将 [ai.json](../../tools/self_managed_deploy/README.md#optional-ai-gateway) 放在私有目录中，权限设为 0600，给 opts 加上 `--ai`。应用节点的私有 Compose 文件会包含服务密钥，限制 Docker 管理权限。

如需先在管理机生成并检查配置，可先执行 `bin/deploy-compact prepare "${opts[@]}"`。install 包含此步骤。备份整个私有目录，独立保存清单摘要。管理机保留完整发布包，远端只收到自己的配置、清单和已提交的源码，只有两台 App 会收到 GeoIP 文件。

## 故障处理

- 命令失败会停在当前阶段。用同一管理机、同一提交、同一私有目录和同一参数重跑。已完成的操作会跳过，健康检查会重跑。安装器保留数据和容器，不自动回滚。不要把安装命令用于升级、添加节点或重建丢失的磁盘。
- 传输中断时先检查目标机上的目录。若尚未写入对应的 sent 文件且确认没有启动服务，将该节点本次创建的两个目录移到安全的备份位置再重跑。安装器拒绝覆盖已有目录。
- 初始化或迁移中断后，先在目标机确认进程已经结束，核对 Kafka 身份、数据库迁移记录或 Temporal 状态。只有确认可安全重试时才按提示追加 `--retry` 和步骤名。不要删除 pending、done 文件或重生成凭据。
- 查看失败节点时进入远端源码根目录，用 `bin/self-managed-deploy --compose "$HOME/.config/posthog-compact/release-1/app-1.json" status` 检查容器。替换目录和节点名以匹配实际环境。不要分享未脱敏的 Compose、inspect 或服务日志。
- 内网检查通过后，分别检查 CLB 两组健康检查、登录、合成事件入库、按 UUID 对账、查询和 Kafka 积压。生产前还需压测及备份恢复演练。
