# 仪表盘影视列表滚轮浏览

适用于“继续观看”和“最近入库”，只调整浏览交互，沿用原有影片数据及点击入口。

- 鼠标悬停在影视列表中，无需点击即可用纵向滚轮横向浏览：向下向右，向上向左。
- 连续滚轮累积目标位置，使用短缓动平滑移动；反向滚动从当前可见位置开始。单次大滚轮事件最多移动约 1.5 张卡片，避免突然跨过多部作品。
- 横向及斜向触控板手势按连续横向增量移动，Shift 加滚轮也横向浏览；浏览器缩放保留原生行为。拖动滚动条或用键盘导航会取消尚未完成的滚轮动画。
- 鼠标位于有影视卡片的列表内时，滚轮只控制该列表：到达左右边缘后继续滚动不带动网页，所有卡片已经显示时也不会带动网页。移出列表后恢复网页滚动；加载中或空列表不拦截滚轮。
- 两端渐隐提示可浏览方向；只有列表悬停或键盘聚焦时才显示操作提示。左右按钮在相应边缘置灰。
- 列表聚焦后支持左右方向键、Home、End；切换用户或入库分类回到开头。后台刷新使用响应到达时的当前位置，避免覆盖请求等待期间的滑动。
- 系统开启“减少动态效果”时即时移动。
- 隐藏两个影视列表的横向滚动条，保留滚轮、触控板、键盘与左右按钮；仍使用横向可滚动容器。
- 两组列表采用纯海报横排，桌面宽度 120px、手机宽度 100px，间距 10px。去掉海报外框和底部文字区域，仅保留电影／剧集标签；继续观看还保留进度条。标题、集数、年份或入库数量、剩余时长在悬停或键盘聚焦时显示于海报内。触屏点击进入详情，按钮的无障碍名称保留影片信息。

## 验证

```sh
node --check runtime/dashboard.js
node --test tests/test_dashboard_browsing.cjs tests/test_dashboard_watching.cjs tests/test_dashboard_status.cjs tests/test_dashboard_trend.cjs tests/test_dashboard_overview.cjs
```

交互测试覆盖连续及反向滚轮、滚轮单位归一、边缘锁定、触控板手势、空列表、键盘焦点、内容或尺寸变化、减少动态效果、整数滚动偏移，以及后台刷新时位置保持。真实页面还需检查滚轮操作时网页纵向位置、左右按钮状态及悬停提示。

2026-10-14 本次按用户反馈将边缘行为改为锁定网页滚动，资源版本为 `dashboard.js?v=20261014-wheel-edge-1`。22 项相关测试通过，飞牛 18091 开发版容器健康。真实页面验证：最近入库停在最右侧 516 时继续滚轮，网页位置保持 1811；最左侧继续滚轮也保持位置。继续观看停在最右侧 668 时，网页位置保持 1362.5。移出影视列表滚动后，网页位置由 1811 正常变为 1923。

边缘锁定截图：`docs/screenshots/dashboard-browsing/edge-locked.jpg`、`docs/screenshots/dashboard-browsing/continue-watching-edge-locked.jpg`。本次回退文件为远端 `dashboard-wheel-edge-backup-20261014.tar.gz`，镜像备份标签为 `vistamirror-admin:before-wheel-edge-20261014`。

随后隐藏横向滚动条，样式版本为 `dashboard.css?v=20261014-scrollbar-hidden-1`。真实页面两个列表的 `scrollbar-width` 与 WebKit 滚动条显示均为 `none`，容器仍为 `overflow-x:auto`；最近入库滚轮横移至 112 时网页位置保持 1717.5。截图为 `docs/screenshots/dashboard-browsing/scrollbar-hidden.jpg`，开发版回退文件为远端 `dashboard-scrollbar-backup-20261014.tar.gz`，镜像备份标签为 `vistamirror-admin:before-hidden-scrollbars-20261014`。卡片尺寸本次未改。

按用户确认改为纯海报横排后，脚本版本为 `dashboard.js?v=20261014-poster-wall-1`，样式版本为 `dashboard.css?v=20261014-poster-wall-2`。27 项相关交互、观看记录及卡片语义测试通过。在 1600px 桌面视口测得海报 120×180、零内边距；在 360px 视口测得 100×150，页面宽度仍为 360px。悬停及键盘聚焦信息层均显示；手机尺寸下继续观看停在末尾 682，继续滚轮后网页位置仍为 1970。保留原有海报选择、按作品聚合及点击入口，最近入库打开作品详情，继续观看打开对应单集或电影详情。

布局截图在 `docs/screenshots/dashboard-poster-wall/`：`desktop.jpg`、`hover.jpg`、`mobile.jpg`。开发版回退文件为远端 `dashboard-poster-wall-backup-20261014.tar.gz`，镜像备份标签为 `vistamirror-admin:before-poster-wall-20261014`。

效果截图：`docs/screenshots/dashboard-browsing/continue-watching.jpg`、`docs/screenshots/dashboard-browsing/recent-library.jpg`。开发版回退文件为远端 `dashboard-browsing-backup-20261014.tar.gz`，镜像备份标签为 `vistamirror-admin:before-dashboard-browsing-20261014`。
