const { app, BrowserWindow, Menu, shell, dialog } = require("electron");
const { spawn } = require("node:child_process");
const fs = require("node:fs");
const http = require("node:http");
const path = require("node:path");

const ROOT_DIR = path.resolve(__dirname, "..");
const PORT = 8765;
const APP_URL = `http://127.0.0.1:${PORT}/organizer?desktop=1`;
const LOG_DIR = path.join(ROOT_DIR, ".cloud-disk");
const DESKTOP_LOG = path.join(LOG_DIR, "desktop.log");
const QUICKLOOK_SOURCE = path.join(ROOT_DIR, "native", "QuickLookPreview.swift");
const QUICKLOOK_BIN = path.join(LOG_DIR, "bin", "quicklook-preview");

let mainWindow = null;
let webProcess = null;
let watcherProcess = null;
let ownsBackend = false;

function appendLog(message) {
  fs.mkdirSync(LOG_DIR, { recursive: true });
  fs.appendFileSync(DESKTOP_LOG, `${new Date().toISOString()} ${message}\n`);
}

function findPython() {
  const candidates = [
    process.env.CLOUD_DISK_PYTHON,
    "/usr/local/bin/python3",
    "/opt/homebrew/bin/python3",
    "/usr/bin/python3",
    "python3"
  ].filter(Boolean);
  return candidates[0];
}

function healthCheck(timeoutMs = 900) {
  return new Promise((resolve) => {
    const request = http.get(`http://127.0.0.1:${PORT}/`, { timeout: timeoutMs }, (response) => {
      response.resume();
      resolve(response.statusCode >= 200 && response.statusCode < 500);
    });
    request.on("timeout", () => {
      request.destroy();
      resolve(false);
    });
    request.on("error", () => resolve(false));
  });
}

function spawnPython(command) {
  const python = findPython();
  const child = spawn(python, ["-m", "cloud_disk", command], {
    cwd: ROOT_DIR,
    env: { ...process.env, PYTHONUNBUFFERED: "1" },
    stdio: ["ignore", "pipe", "pipe"]
  });
  child.stdout.on("data", (data) => appendLog(`[${command}] ${data.toString().trimEnd()}`));
  child.stderr.on("data", (data) => appendLog(`[${command}:err] ${data.toString().trimEnd()}`));
  child.on("exit", (code, signal) => appendLog(`[${command}] exited code=${code} signal=${signal}`));
  return child;
}

function runCommand(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, options);
    let stdout = "";
    let stderr = "";
    child.stdout?.on("data", (data) => {
      stdout += data.toString();
    });
    child.stderr?.on("data", (data) => {
      stderr += data.toString();
    });
    child.on("error", reject);
    child.on("exit", (code) => {
      if (code === 0) resolve({ stdout, stderr });
      else reject(new Error(stderr.trim() || `${command} exited with ${code}`));
    });
  });
}

async function ensureQuickLookHelper() {
  fs.mkdirSync(path.dirname(QUICKLOOK_BIN), { recursive: true });
  const sourceStat = fs.statSync(QUICKLOOK_SOURCE);
  const needsBuild = !fs.existsSync(QUICKLOOK_BIN) || fs.statSync(QUICKLOOK_BIN).mtimeMs < sourceStat.mtimeMs;
  if (!needsBuild) return QUICKLOOK_BIN;
  appendLog("Building native Quick Look helper");
  await runCommand("xcrun", ["swiftc", QUICKLOOK_SOURCE, "-o", QUICKLOOK_BIN, "-framework", "Cocoa", "-framework", "Quartz"], {
    cwd: ROOT_DIR
  });
  return QUICKLOOK_BIN;
}

async function selectedLocalPath() {
  if (!mainWindow) return "";
  return mainWindow.webContents.executeJavaScript(`
    (() => {
      try {
        if (typeof selectedLocalFile !== 'function') return '';
        return selectedLocalFile();
      } catch (error) {
        return '';
      }
    })()
  `);
}

async function nativeQuickLookSelected() {
  const filePath = await selectedLocalPath();
  if (!filePath) {
    await mainWindow?.webContents.executeJavaScript("typeof previewSelected === 'function' && previewSelected()");
    return;
  }
  try {
    const helper = await ensureQuickLookHelper();
    const child = spawn(helper, [filePath], {
      cwd: ROOT_DIR,
      detached: true,
      stdio: ["ignore", "ignore", "pipe"]
    });
    child.stderr.on("data", (data) => appendLog(`[quicklook:err] ${data.toString().trimEnd()}`));
    child.unref();
  } catch (error) {
    appendLog(`native quicklook failed: ${error.stack || error}`);
    await mainWindow?.webContents.executeJavaScript("typeof previewSelected === 'function' && previewSelected()");
  }
}

async function ensureBackend() {
  if (await healthCheck()) {
    appendLog("Using existing backend on 127.0.0.1:8765");
    return;
  }
  ownsBackend = true;
  appendLog("Starting bundled Python backend");
  watcherProcess = spawnPython("run");
  webProcess = spawnPython("web");
  const startedAt = Date.now();
  while (Date.now() - startedAt < 15000) {
    if (await healthCheck()) return;
    await new Promise((resolve) => setTimeout(resolve, 350));
  }
  throw new Error("后端服务启动超时，请查看 .cloud-disk/desktop.log");
}

function stopBackend() {
  if (!ownsBackend) return;
  for (const child of [webProcess, watcherProcess]) {
    if (child && !child.killed) child.kill("SIGTERM");
  }
}

function createMenu() {
  const template = [
    {
      label: "cloud-disk",
      submenu: [
        { role: "about" },
        { type: "separator" },
        {
          label: "打开日志目录",
          click: () => shell.openPath(LOG_DIR)
        },
        { type: "separator" },
        { role: "quit", label: "退出" }
      ]
    },
    {
      label: "文件",
      submenu: [
        {
          label: "原生预览所选文件",
          accelerator: "Space",
          click: () => nativeQuickLookSelected()
        },
        {
          label: "网页预览所选文件",
          accelerator: "CommandOrControl+Space",
          click: () => mainWindow?.webContents.executeJavaScript("typeof previewSelected === 'function' && previewSelected()")
        },
        {
          label: "打开或进入所选项",
          accelerator: "Enter",
          click: () => mainWindow?.webContents.executeJavaScript("typeof openEntry === 'function' && openEntry()")
        },
        {
          label: "取消上传",
          accelerator: "Esc",
          click: () => mainWindow?.webContents.executeJavaScript("typeof closePreview === 'function' && closePreview(); typeof cancelUpload === 'function' && cancelUpload()")
        }
      ]
    },
    {
      label: "视图",
      submenu: [
        { role: "reload", label: "重新加载" },
        { role: "toggleDevTools", label: "开发者工具" },
        { type: "separator" },
        { role: "resetZoom", label: "实际大小" },
        { role: "zoomIn", label: "放大" },
        { role: "zoomOut", label: "缩小" }
      ]
    }
  ];
  Menu.setApplicationMenu(Menu.buildFromTemplate(template));
}

async function createWindow() {
  mainWindow = new BrowserWindow({
    width: 1500,
    height: 940,
    minWidth: 980,
    minHeight: 620,
    title: "cloud-disk 网盘整理",
    backgroundColor: "#f4f6f8",
    webPreferences: {
      nodeIntegration: false,
      contextIsolation: true
    }
  });
  mainWindow.on("closed", () => {
    mainWindow = null;
  });
  await mainWindow.loadURL(APP_URL);
}

app.on("window-all-closed", () => {
  if (process.platform !== "darwin") app.quit();
});

app.on("before-quit", stopBackend);

app.whenReady().then(async () => {
  try {
    createMenu();
    await ensureBackend();
    await createWindow();
  } catch (error) {
    appendLog(`startup failed: ${error.stack || error}`);
    dialog.showErrorBox("cloud-disk 启动失败", String(error.message || error));
    app.quit();
  }
});
