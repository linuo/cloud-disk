# cloud-disk

`cloud-disk` 是一个面向个人使用的百度网盘整理与本地上传工具。它提供左右双栏文件管理界面，可以在本地目录和百度网盘目录之间传输文件，并支持把已经上传成功的本地文件移入暂存目录，帮助你把“不常看但要保存”的内容快速转移到网盘。

当前项目偏 macOS 自用场景，已经有 Electron 桌面版和浏览器版。桌面版支持 macOS Quick Look 预览本地文件。

## 当前能力

- 左右双栏文件管理：每一侧都可以切换“本地”或“网盘”。
- 本地浏览：默认打开 `~/0.common`，支持进入目录、排序、新建文件夹、新建 txt、重命名、剪切、复制、粘贴、移入废纸篓。
- 网盘浏览：支持进入目录、分页加载大目录、新建文件夹、重命名、删除。
- 本地上传到网盘：支持选择文件或目录上传到另一侧网盘目录。
- 上传并暂存：上传校验成功后，把本地文件或目录移入工程下的 `staging/`，默认保留 7 天，之后移入 macOS 废纸篓。
- 断点续传式清单：上传任务会写入 `.cloud-disk/manual-upload-tasks/`，再次上传同一批文件时会根据清单跳过已完成项。
- 5 个文件并行上传：目录上传时默认并发上传 5 个文件。
- 上传进度面板：显示总数、已完成、跳过、失败、当前文件和失败清单。
- macOS 桌面体验：空格键使用 Quick Look 预览本地文件，双击本地文件用默认应用打开。
- 常驻投递目录：也可以把文件放入 `inbox/`，稳定后自动上传到配置的网盘目录。

## 重要限制

- 本项目是个人本地工具，不是多用户服务。
- 百度网盘开放接口可能限流、超时，尤其是包含大量文件的目录。
- 同名远端文件可能被覆盖。上传前请确认目标目录。
- 5 并发上传会更快，但也更容易触发接口波动；如果百度侧限制变严格，需要降低并发数。
- 当前主要在 macOS 上开发和验证，Windows/Linux 未作为主要目标。
- 百度个人体验 token 适合验证 MVP；长期稳定使用仍建议按百度要求完成正式接入和审核。

## 准备百度网盘接入

1. 到百度网盘开放平台创建应用。
2. 获取 AppKey、SecretKey 和 Access Token。
3. 复制配置模板：

   ```bash
   cp config.example.toml config.toml
   ```

4. 填写 `config.toml`：

   ```toml
   [baidu]
   app_key = "你的 AppKey"
   secret_key = "你的 SecretKey"
   access_token = "你的 Access Token"
   redirect_uri = "oob"
   remote_root = "/tmp"
   mcp_server_dir = "vendor/baidu-netdisk-mcp/src/baidu-netdisk"
   ```

`config.toml` 包含私密信息，已经被 `.gitignore` 忽略。不要提交或分享它。

## 安装百度官方 MCP 上传工具

上传动作通过百度官方 Python stdio MCP 工具完成。当前工程默认查找：

```text
vendor/baidu-netdisk-mcp/src/baidu-netdisk
```

公开发布时建议不要把第三方仓库的虚拟环境提交进去。可以选择下面任一方式管理 MCP：

- 作为 Git submodule 引入百度官方 MCP 仓库。
- 不提交 `vendor/`，让用户按 README 自行 clone 到指定目录。
- 如果直接 vendored 发布，请先核对百度官方 MCP 仓库的 LICENSE 和再分发限制。

安装 MCP 依赖：

```bash
uv sync --directory vendor/baidu-netdisk-mcp/src/baidu-netdisk
```

## 运行

### 桌面版

安装 Electron 依赖：

```bash
npm install
```

启动桌面版：

```bash
npm run desktop
```

桌面版会优先复用已经运行的 `127.0.0.1:8765` 服务；如果服务没有启动，会自动拉起：

```bash
python3 -m cloud_disk web
python3 -m cloud_disk run
```

桌面版日志位于：

```text
.cloud-disk/desktop.log
```

### 浏览器版

启动本地服务：

```bash
./scripts/start.sh
```

打开：

```text
http://127.0.0.1:8765
http://127.0.0.1:8765/organizer
```

查看或停止服务：

```bash
./scripts/status.sh
./scripts/stop.sh
```

前台运行：

```bash
python3 -m cloud_disk run
python3 -m cloud_disk web
```

## 桌面版快捷键

- `Space`：使用 macOS Quick Look 预览本地所选文件。
- `CommandOrControl + Space`：使用应用内网页预览。
- `Enter`：用系统默认应用打开本地所选文件。
- `Esc`：关闭预览或取消当前上传。
- `Tab`：切换左右活动栏。
- `↑` / `↓`：在活动栏内移动选择。
- `Shift + ↑/↓`：连续多选。
- `Backspace` 或 `Command + ↑`：返回上级目录。
- `Delete` 或 `Command + Backspace`：删除网盘项或将本地项放入废纸篓。
- `Command + R`：刷新活动栏。
- `Command + N`：在活动栏中新建文件夹。

## 常驻投递目录

`inbox/` 是自动上传投递目录。程序会等待文件大小和修改时间连续稳定达到 `stable_seconds` 后再上传，避免上传尚未写完的文件。

自动上传成功后：

1. 记录上传历史到 `.cloud-disk/history.sqlite3`。
2. 严格校验远端路径和大小。
3. 把本地文件移入 `staging/`。
4. 默认保留 7 天后移入 macOS 废纸篓。

## 手动上传与清单

在整理页中选择本地文件或目录后，可以：

- `上传`：只上传，保留本地文件。
- `上传并删除`：上传成功后移入 `staging/` 暂存，不会立即永久删除。

每个手动上传任务都会生成清单：

```text
.cloud-disk/manual-upload-tasks/<task-id>.json
```

清单记录每个文件的远端路径、大小、状态和错误信息。它用于：

- 暂停/取消后知道哪些已上传、哪些未上传。
- 再次上传同一目录时跳过已经校验完成的文件。
- 生成失败报告。
- 在百度网盘目录列表接口很慢时，为刚上传过的目录提供本地缓存列表。

## 大目录行为

百度网盘目录包含大量文件时，接口可能很慢。当前处理方式：

- 网盘目录默认分页加载，每次取 100 条。
- 表格底部提供“加载更多”。
- 如果百度接口超时，界面会显示错误并允许刷新，而不是一直卡在加载中。
- 对刚上传过、已有本地清单的目录，会优先用本地清单展示。

## 测试和发布前检查

运行完整检查：

```bash
./scripts/prepublish-check.sh
```

它会执行：

- Python 编译检查。
- 单元测试。
- Electron 和页面内嵌 JavaScript 语法检查。
- 简单的密钥和本地绝对路径扫描。

也可以手动运行：

```bash
python3 -m compileall -q cloud_disk tests
python3 -m unittest discover -s tests -v
node --check electron/main.cjs
```

## 发布到 GitHub 前

公开发布前请务必：

1. 确认 `config.toml` 没有被提交。
2. 确认 `.cloud-disk/`、`staging/`、`inbox/`、`node_modules/`、`__pycache__/` 没有被提交。
3. 轮换已经暴露过的百度 AppKey、SecretKey、Access Token。
4. 确认 `vendor/baidu-netdisk-mcp` 的发布方式和 LICENSE。
5. 运行 `./scripts/prepublish-check.sh`。

## 许可证

本项目使用 MIT License。见 [LICENSE](LICENSE)。
