# 头像状态选择器

`StatusPicker` 提供 Online、Focus、Do Not Disturb。六个宿主入口共享同一个 DOM 引擎。头像、图标和样式内嵌在引擎中，动效由 `requestAnimationFrame` 和 CSS 实现。

## 本地预览与构建

使用 Node.js 22.15 或更新版本。预览页可直接使用原生入口。

```sh
cd packages/status-picker
npm run demo
```

打开终端输出的本地地址。预览页提供可复制的 React 示例。`npm run build` 从 `motion-runtime.ts` 生成浏览器可直接加载的 `motion-runtime.js`。维护 VistaMirror 时，运行 `npm run build:runtime` 将引擎和编译后的动效模块复制到 Docker 管理使用的静态目录。

## React

在 React 项目中安装依赖，并复制 `StatusPicker.tsx`、`StatusPickerEngine.js`、`StatusPickerEngine.d.ts`、`motion-runtime.ts` 和生成的 `motion-runtime.js` 到同一目录。

```sh
npm install react react-dom
```

```tsx
import { StatusPicker } from "./StatusPicker";

export default function App() {
  return <StatusPicker />;
}
```

也可使用 `<StatusPicker options={{ status, onStatusChange: setStatus, height: 540 }} />` 由宿主管理状态。预设为 `online`，初始收起。`open` 可在运行时更新开合，`reducedMotion` 覆盖系统设置。`height` 接受像素数值或 CSS 高度。选中不同状态时回调一次。更新状态或重选当前状态时不回调。

## 其他入口

| 宿主 | 入口 |
| --- | --- |
| Vue 3 | 从 `adapters/vue.js` 导入 `StatusPicker`，传入 `:options="options"`。 |
| Svelte 5 | 导入 `adapters/StatusPicker.svelte`，传入 `{options}`。 |
| Solid | 从 `adapters/solid.js` 导入 `StatusPicker`，传入 `options={options()}`。 |
| Preact | 从 `adapters/preact.js` 导入 `StatusPicker`，传入 `options={options}`。 |
| Vanilla | 从 `adapters/vanilla.js` 导入 `mountStatusPicker`。 |

各框架入口使用宿主本身的生命周期和依赖。React 与 React DOM 只用于 React 宿主。以新的选项对象更新组件，保留实例即可保留当前状态。

```js
import { mountStatusPicker } from './adapters/vanilla.js';

const picker = mountStatusPicker(document.querySelector('#picker'), {
  status: 'online',
  onStatusChange: status => console.info(status),
});
picker.update({ status: 'focus' });
// 宿主卸载时调用 picker.destroy()。
```

## VistaMirror

在 **Docker 管理 → 容器** 的卡片视图，点击目标容器卡片右上角的圆点，再点选具体操作。操作会直接进入现有任务队列，执行结果在「活动」中查看。Docker 卡片使用同一套动画引擎的紧凑模式。
