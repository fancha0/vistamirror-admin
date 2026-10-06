# AI 服务兼容配置

模型名称不决定调用协议，请按服务商文档选择协议。旧配置保持 Chat Completions 行为。

| 协议 | 接口根地址示例 | 调用路径 | 自动鉴权 |
| --- | --- | --- | --- |
| Chat Completions | https://服务商/v1 | /chat/completions | Bearer |
| Responses | https://服务商/v1 | /responses | Bearer |
| Claude Messages | https://api.anthropic.com/v1 | /messages | x-api-key |
| Gemini | https://generativelanguage.googleapis.com/v1beta | /models/模型:generateContent | x-goog-api-key |

## 建议操作

1. 填写协议、根地址、密钥和模型 ID。模型列表读取失败时仍可手动填写。
2. 不确定模型是否支持温度、回复长度参数时，选择“服务商默认”。Claude Messages 必须发送回复上限。
3. Chat Completions 可选择 `max_tokens` 或 `max_completion_tokens`；具体支持情况取决于模型与网关。
4. 在连接实验室分别选择文字回复、流式回复和 Agent 工具调用（两轮）测试。工具测试只调用本地无副作用探针，验证模型调用和结果回传，不执行业务操作。测试使用当前表单，不保存配置；每次测试可能产生调用费用。
5. 保存模型配置后再验证 Telegram 实际问答。关闭流式可改用普通请求。

自定义请求头填写 JSON 对象，可配置 User-Agent 或 API 版本。留空保留已有值，填写后整体替换，勾选清除才删除。API Key 与请求头值不会通过配置接口回传或保存到浏览器本地缓存。鉴权头请通过专用鉴权选项设置；支持无鉴权的本地服务。

## 故障反馈

- 401：鉴权失败。
- 402：上游余额或额度不足，需要在服务商侧处理。
- 403：权限或网关拒绝；模型列表被拒绝不等于对话接口不可用。
- 404：核对协议、根地址与模型 ID。
- 429：限流。

上述权限、额度和限流错误不会自动切换普通请求重试。仅当上游明确报告不支持 stream 时，Telegram 流式调用允许回退普通请求；既有上下文超限压缩重试保留。

## 范围与验证

当前适配文字问答、模型列表、普通与 SSE 流式响应。原生 Claude/Gemini 使用模型默认思考策略；不宣称支持所有模型参数或多模态。原生函数调用通过下述 Agent 模式使用。模型列表当前读取首批结果，最多展示 500 项，未列出的模型可手动输入。

回归测试覆盖四种协议的请求、回复、鉴权、可选参数、凭据脱敏和错误回退。浏览器使用模拟接口检查保存、测试反馈与 390px 窄屏；不等同于真实供应商付费调用或飞牛部署验证。

## 协议参考

- [OpenAI Responses API](https://developers.openai.com/api/reference/cli/resources/responses/methods/create)
- [OpenAI 流式响应](https://developers.openai.com/api/docs/guides/streaming-responses)
- [Claude API](https://platform.claude.com/docs/en/claude_api_primer)
- [Claude 流式响应](https://platform.claude.com/docs/en/build-with-claude/streaming)
- [Gemini GenerateContent](https://ai.google.dev/api/generate-content)
- [Gemini 模型列表](https://ai.google.dev/api/models)

## Agent 多步执行

在 AI 配置的“问答模式”选择 **Agent · 多步工具执行**，保存后 Telegram 问答使用模型原生工具调用。规则问答保持原有行为。文字连接测试仅验证文字回复，不代表模型支持工具调用。

Agent 会把工具结果回传给模型，由模型选择下一步工具或汇总结果。四种协议分别使用原生 function/tool 调用，保留提供商要求的会话签名。首批工具覆盖媒体身份、入库、目录、详情、播放历史、缺集、影巢搜索，以及 MoviePilot 搜索、订阅和任务查询。

配置页底部的“Agent 助手工作台”使用已保存配置，可观察工具返回记录并停止任务。网页与 Telegram 均支持只读查询，以及确认后的媒体库扫描、缺集巡检、指定 Emby 计划任务；确认结果回到原会话，模型可以继续查询和汇总。不会自动下载、转存或删除。

默认最多 6 轮模型请求，最多 10 次工具调用；重复查询会停止。单轮模型请求的网络等待上限为 60 秒；90 秒任务预算在模型与工具调用之间检查，停止请求也在当前调用结束后生效，不能强行中断已经发出的外部请求。网页任务记录在当前服务器进程内保留约一小时，待确认操作 10 分钟后失效；页面刷新后恢复本会话任务展示，服务器进程重启不会恢复任务。每个浏览器会话同时只运行一个任务。

示例：`先查《仙逆》是否入库，再查缺集和 MoviePilot 订阅情况，告诉我还缺什么。`

工具不可用、权限不足或模型不支持原生工具调用时会明确返回失败，不会静默降级并假装完成。工具轨迹记录名称、返回状态和耗时，不展示内部思维链。试运行会按实际轮次产生模型调用费用。

协议参考：[OpenAI 工具调用](https://developers.openai.com/api/docs/guides/function-calling)、[Claude 工具结果](https://platform.claude.com/docs/en/agents-and-tools/tool-use/handle-tool-calls)、[Gemini 工具调用](https://ai.google.dev/gemini-api/docs/generate-content/function-calling)。

### Agent 请求诊断

Chat Completions 的 Agent 遵循“流式请求”设置，聚合完整工具参数后才执行；断流、截断、额度错误均直接失败，不自动重复付费请求。其他三种原生协议的 Agent 当前仍使用完整响应适配。

网页 Agent、连接测试和 Telegram 会记录实际模型、服务域名、协议、环境变量覆盖字段、进程 ID 和 AI 运行版本。密钥仅生成进程内可比对的随机加盐指纹，不写入明文或密钥片段；重启后指纹变化。日志不记录用户问题或模型推理。若出现 402，请按同一时刻日志核对服务商与模型额度；不能仅凭连接测试成功认定 Agent 或 Telegram 已可用。

### 网络路由与 Agent 超时诊断（2026-09-28）

- 模型列表、模型测试、Agent 模型请求，以及 Telegram/Agent 的 TMDB 查询统一使用全局网络代理。`APP_NETWORK_PROXY_URL` 优先于“网络与服务”中保存的代理；未配置时保留系统 `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY` 行为。Telegram 消息收发仍使用通知渠道自己的代理。
- Agent 可调用只读 `diagnose_network` 工具，从 VistaMirror 服务端检测 TMDB、Telegram 以及已保存模型服务的 HTTP 连通性、实际代理路由和响应耗时。目标固定，不接受对话中的任意 URL；不携带 API Key、Bot Token 或聊天内容，不跟随重定向，不产生模型调用。401/403 等 HTTP 响应只证明网络可达，不代表 API 可用。
- 此工具仍需要模型先成功返回工具调用。模型本身连接失败时不能依赖 Agent 自行诊断，应使用界面的网络检测与服务端日志。
- `telegram_ai_agent_finished` 和 `web_ai_agent_finished` 日志增加 `modelRequests`：每轮记录代理路由、响应头耗时 `headersMs`、首个完整流数据行耗时 `firstLineMs`、最后一行耗时 `lastLineMs`、读取字节/事件数、结束原因、所处阶段及总耗时。只记录计数与阶段，不记录回复正文、工具参数或密钥。
- 读取超时区分“已收到响应头但尚无完整流数据行”和“已收到事件但中途停顿”。`firstLineMs` 不是底层首字节耗时；残缺行或非流式读取在完成前无法精确统计已收到的字节。
- Chat Completions 收到完整的 `finish_reason` 事件后立即完成组装，避免等待兼容网关额外发送 `[DONE]` 或关闭连接。缺少终止标记、截断或过滤的回复仍然失败，不执行不完整工具调用。未增加自动重试，不重复提交可能计费的模型请求。

### Agent 助手任务闭环（2026-09-29）

AI 配置底部升级为 Agent 助手工作台：输入目标、显示当前模型/工具阶段、查看执行记录、继续追问、刷新恢复任务，以及确认执行。任务记录按登录会话隔离并保留一小时（进程内，重启后不恢复）；对话摘要继续保存在现有会话存储。停止只阻止后续步骤，不撤销已经向服务器提交的操作。

可查询媒体身份、媒体库、缺集、播放记录、MoviePilot 搜索/订阅/任务、网络连通性、Emby 任务状态和媒体库列表。只读工具失败允许模型修正参数或重试一次；成功的重复请求和持续失败会终止循环。

可确认执行：指定媒体库扫描、全部媒体库扫描、缺集巡检、按完整名称选定的 Emby 计划任务。先读取真实目标，生成明确的操作摘要；网页确认绑定登录会话，Telegram 确认绑定聊天及群内发起用户，10 分钟内有效，一次性消费。确认后执行结果送回原模型会话，助手可继续核对状态或汇总。模型汇总失败仍展示实际提交回执；执行请求超时不自动重试，以免重复提交。任务名称或媒体库在确认前变化会拒绝执行。

没有开放任意命令、任意 API、自动删除媒体或任意配置修改。下载/订阅创建等尚未提供经确认执行的适配器时，助手必须明确说明不支持。Emby 接收扫描/计划任务请求仅代表提交成功，不能说成后台任务已完成。所有真实模型轮次按已配置服务商计费；工具确认也可能产生后续模型轮次。

### Docker 查询与过载重试（2026-09-29）

- `list_docker_containers` 读取当前挂载的本机 Docker 名称、状态和端口，每页 15 项；支持名称、运行状态筛选以及“第2页”等分页。返回总数和下一页查询，不能把一页误报为全部。
- `query_docker_resources` 每页最多采集 8 个容器的 CPU 与内存。缺失指标表示未运行或采集失败，不当作零；单页不代表全服务器排名。两个工具均不返回环境变量、Labels 或日志，不提供启动、重启、删除等写操作。
- 仅明确过载、限流与 HTTP 500/502/503/504/529 临时错误进入重试；整个任务最多额外请求 2 次，退避 1 秒、2 秒，仍受总时间预算约束。重试只重发当前模型轮次，不重新执行已完成工具，确认后继续执行也共享重试额度。服务商仍可能按请求收费。
- 余额或配额不足、401/403、普通超时、未知错误和不完整工具参数不会自动重试。网页显示等待重试进度；超过次数返回中文提示。诊断记录包含 retryCount。
