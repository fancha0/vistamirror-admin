# Docker 更新拉取修复（2026-10-19）

## 诊断与变更

- cloud-media-sync 本次任务排队 0 秒；镜像准备 1461.3 秒、下载 4500.3 秒，容器切换约 28 秒。阶段标签是进度事件分类累计，不等于每个镜像源的独立耗时。
- NAS Docker daemon 原配置代理 192.168.5.9:7890，镜像源为 docker.1ms.run、docker.fnnas.com、registry.hub.docker.com。入口 HTTP 401 属于正常鉴权挑战，不能用作失败或速度结论。
- 公开镜像 imaliang/cloud-media-sync:latest 的 linux/amd64 清单共 34 层，压缩合计约 354.2 MiB。采样最大层 1 MiB：官方链路经代理 HTTP 206，样本含连接耗时 3.19 秒；直连失败。第二次官方清单请求出现 8 秒超时，说明链路仍有抖动，不能承诺完整下载速度。
- 独立镜像源对照：1ms 清单可读、镜像层样本请求 URLError；fnnas 返回鉴权挑战但诊断脚本无法确认其 token realm，未完成实际层测试，不据此宣称它故障；registry.hub.docker.com 同一镜像配置摘要 4b92ee50ac5d，实际层样本 HTTP 206、1 MiB 含连接耗时 1.65 秒。采样不是持续带宽测试。
- 按保留已验证链路的方案，将 daemon 镜像源收敛为 https://registry.hub.docker.com，保留代理。备份 /etc/docker/daemon.json.vistamirror-backup-20261019-184228；dockerd --validate 通过后发送 SIGHUP 热加载，未重启 daemon。验证 PID 不变，44 个运行容器的 ID、启动时间、重启次数全部相同。参考 [Docker 热加载配置说明](https://docs.docker.com/reference/cli/dockerd/#configuration-reload-behavior)。飞牛界面之后重新保存 Docker 配置可能覆盖手动调整，应检查生效源。

## 程序保护

- 总拉取时限默认 1500 秒；下载／等待层无有效进展默认 180 秒；存在解压中的层时，无有效进展窗口默认 600 秒。有效进展是新增字节或新完成的层；重复事件与普通心跳不延长时限。层重新下载归零后，后续新增字节仍计为有效进展。
- 独立看守线程在静默阻塞期间关闭本次 Engine HTTP 连接；正常读取事件也检查时限。不是仅在收到消息时检查。连接关闭终止本任务等待，不声称能强制终止其他客户端共享的同镜像拉取。
- 超时／停滞／流提前结束均让镜像准备失败，不进入容器切换。成功必须收到 Docker Status 完成标记；健康检查、原容器保护、匿名卷和网络保留、失败回滚逻辑沿用现有实现。
- 操作记录保留已知下载量、层数、平均／峰值速度和收到的重试提示次数；记录层下载完成与大小。已知下载量不代表全镜像大小或包括所有重试流量，重试提示次数也不代表 daemon 所有内部重试。

可在 VistaMirror 容器 environment 中覆盖（单位秒）：

```yaml
environment:
  APP_DOCKER_PULL_TOTAL_SECONDS: '1500'
  APP_DOCKER_PULL_STALL_SECONDS: '180'
  APP_DOCKER_PULL_EXTRACT_STALL_SECONDS: '600'
```

## 验证与发布边界

- 41 项 Python 基础设施回归在开发容器临时目录通过，包含本地 Unix Socket 的静默连接、重复心跳、持续字节下总时限、解压宽限、流提前结束、完成后指标保留及原有容器更新保护。
- 本机同批完整测试缺少 Crypto 且沙箱限制 Unix Socket，因此完整验收使用容器依赖；本机非加密测试、授权的隔离 Socket 测试、Node 语法及差异空白检查也通过。
- 已发布到 vistamirror-admin-dev，镜像 sha256:a8444538aa34a77d94a963d57065d42f0a3d0ac1c57ca60953753ccb7875ccdc，running healthy；四个部署文件 SHA256 与本地一致。发布前确认没有活动 Docker 操作。
- 前端与后端源文件回退包：/vol3/1000/docker/vistamirror-dev/docker-pull-backup-20261019.tar.gz；旧开发镜像：vistamirror-admin:before-pull-guard-20261019。
- 没有更新、重启业务容器，没有发布 GitHub／Docker Hub。未执行新的完整业务镜像更新，因此不声称真实更新已从 100 分钟降到某个数值；下一次更新可用新增记录验收。
