# 播放通知海报兜底（2026-10-20）

## 已确认原因与行为

- 原播放 webhook 链路只对 start 调用海报解析，pause/resume/stop 被刻意设为纯文字。此次统一四种已启用播放通知的海报处理，不改变路由开关、去重和观看时长逻辑。
- 继续复用共享候选 helper：单集优先剧集主图，其次父级主图、条目主图和 PrimaryImageItemId；电影优先自身主图。候选 ID、tag、source 用于二进制与同候选 URL 回退，不按片名猜测另一部影视。
- 候选不存在或全部无法读取时，使用 runtime/assets/branding/logo-fallback-1024.png 内置品牌图，作为 default_poster；直接上传本地 PNG 字节，不依赖 NAS 公网地址或第三方图床。
- Telegram 拒绝真实图片 URL 时，可尝试上传本地默认图；图片通道最终不可用仍保留文字通知，不承诺 Telegram 服务故障时仍能显示图片。
- 播放通知正文超过图片说明限制时先发图片，再发完整文字和原有按钮，不因正文过长静默丢图。非播放通知的原有长文字行为保留。图片送达后正文失败不再回头重复发送其他图片。
- 默认图使用现有 VistaMirror 品牌资产，不伪装成匹配成功的影视海报。最终 source 日志标明 default_poster，mode 仍区分二进制／URL／纯文字。

## 验证与发布

- 56 项通知回归通过：33 项 notification 系列测试、23 项播放卡片测试；在本地和开发容器隔离目录均通过。
- 新增覆盖：本地 PNG 存在、缺失与全部候选读取失败、远程图片拒绝后的默认上传、图片最终失败保留文字、长正文同时保留图片和全文、正文发送失败不重复图片。现有二进制及 URL 使用同候选、按钮保留、去重与时长测试继续通过。
- 未主动向 Telegram 发送测试消息；真实送达由实际播放事件验证，模拟发送通过不等于端到端送达。
- 开发版源文件备份：飞牛开发目录父级 notification-poster-backup-20261020.tar.gz；新文件 backend_modules/notification_poster.py 回退时一并考虑；旧镜像 vistamirror-admin:before-notification-poster-20261020。
- 本轮没有 GitHub 或 Docker Hub 发布，没有改 Emby 元数据或其他容器。
- 发布时常规构建访问 auth.docker.io 发生鉴权连接超时，服务保持旧版本；随后使用已备份本地镜像叠加三个修复文件完成离线构建，不修改依赖。部署镜像 sha256:328371bcc18d3ef8786154427230318d8bd74472267b714b154f4bffab6ab8e6；容器 running healthy，三个代码文件及默认图 SHA256 与本地一致，默认图可读 165965 字节。
