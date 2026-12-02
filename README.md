# gdrive-to-s3

> 本项目由 **Google Antigravity (Gemini 4 Neon)** 设计与编写。

专为 **Cloudreve v4 + Google Drive OAuth2 + 有限临时磁盘（≤20GB）** 场景打造的单二进制 Go S3 兼容网关，适合大文件/番剧归档。

## 核心特性

- **单静态二进制（零 CGO）**：基于 Go + 纯 Go SQLite（`modernc.org/sqlite`），直接编译为单个可执行文件或 ~20MB Docker 镜像。
- **滑动窗口「边收边推」分片上传**：
  - 浏览器直传 `UploadPart` 先落本地临时盘并秒回 `ETag`。
  - 后台调度器一旦凑齐连续分片，自动按 Google Drive 要求的 **256 KiB 整数倍** 通过 Resumable Upload 推往 Google Drive，**推送确认后立刻删除本地分片文件**。
  - 哪怕上传 30GB+ 蓝光原盘，本地实际仅占用当前在途/乱序的少量分片；同时内置 `TEMP_SOFT_LIMIT`（16G 背压）与 `TEMP_HARD_LIMIT`（18G 硬上限）双重防护，永不爆盘。
- **跨重启断点续传**：`UploadId`、已推字节偏移、Google Drive Resumable Session URI 及分片记录全部持久化在 SQLite。
- **Cloudreve v4 深度适配**：
  - 完整 AWS SigV4 Header 签名 + **Presigned URL 预签名直传/直链下载** + `aws-chunked` 流式解码。
  - 支持 `PutBucketCors`（Cloudreve 后台一键配置 CORS）、`OPTIONS` 预检并暴露 `ETag`。
  - `GetObject` 完整透传 HTTP `Range`（网页/PotPlayer/Infuse 播番拖拽秒开），支持 `response-content-disposition` / `response-content-type` 覆盖下载文件名。
  - 支持 `CopyObject`（Google Drive 服务端零流量拷贝）、`DeleteObjects` 批量删除、`ListObjectsV2` 前缀加速列举。
- **防限流优化**：SQLite 缓存「路径 ↔ Google Drive `fileId`」，并发建目录加锁防重复文件夹，遇到 429/5xx 自动指数退避重试。

---

## 快速部署（Docker Compose）

### 1. 在 Google Cloud Console 创建 OAuth2 凭证
1. 打开 [Google Cloud Console](https://console.cloud.google.com/)，新建项目并启用 **Google Drive API**。
2. 配置 **OAuth 同意屏幕**（选择 External，测试用户里把你自己的 Google 账号加上）。
3. 进入 **凭据 → 创建凭据 → OAuth 客户端 ID**，应用类型选 **桌面应用（Desktop app）**（它原生允许 `http://127.0.0.1:8787/callback` 回调），记下 `Client ID` 和 `Client Secret`。

### 2. 准备 `config.toml`
```bash
cp config.toml.example config.toml
# 编辑 config.toml，填入 [gdrive] 的 client_id / client_secret 与 [s3] 的 access_key / secret_key
```
（程序默认自动加载当前目录 `./config.toml` 或容器内 `/data/config.toml`，也可以通过 `-c /path/to/your.conf` 指定任意 `.toml` / `.conf` 路径；如需临时覆盖个别字段，环境变量优先级高于配置文件。）

### 3. 完成一次 OAuth2 授权（生成 `data/token.json`）
```bash
docker compose build
docker compose run --rm gdrive-s3 auth
```
终端会打印一个 Google 授权链接：
1. 在你本地电脑浏览器打开该链接并登录授权。
2. 授权后浏览器会跳转到 `http://127.0.0.1:8787/callback?state=...&code=...`（远程服务器部署时浏览器显示无法访问属于正常现象）。
3. **复制浏览器地址栏的完整 URL**（或其中 `code=` 后面的值）粘贴回终端回车即可，授权成功后会自动生成 `./data/token.json`。

### 4. 启动服务
```bash
docker compose up -d
docker compose logs -f
```

---

## Cloudreve v4 存储策略配置

在 Cloudreve v4 后台 **存储策略 → 添加存储策略 → S3 兼容**：

| 配置项 | 填写示例 |
|---|---|
| **Bucket 名称** | `anime`（需与 `.env` 中 `S3_BUCKET` 一致） |
| **Endpoint** | `https://s3.你的域名.com`（或内网 `http://gdrive-s3:9000`） |
| **AccessKey / SecretKey** | 与 `.env` 中 `S3_ACCESS_KEY` / `S3_SECRET_KEY` 一致 |
| **Region** | `us-east-1` |
| **强制路径风格（Force Path Style）** | **务必开启！** |
| **分片大小（Chunk Size）** | 推荐 `10MB` ~ `20MB`（均为 256 KiB 整数倍，边收边推效率最高） |
| **跨域策略（CORS）** | 直接点击 Cloudreve 提供的自动配置按钮即可 |

### Nginx 反向代理注意事项（极其重要）

如果你用 Nginx 给 `gdrive-s3` 套 HTTPS 域名，务必配置以下参数，否则 SigV4 签名会失败或大文件分片会报错：

```nginx
server {
    listen 443 ssl http2;
    server_name s3.example.com;

    # 允许单分片大小（需大于 Cloudreve 设置的分片大小）
    client_max_body_size 100m;
    # 关闭请求与响应缓冲，实现真正流式上传和秒播番剧
    proxy_request_buffering off;
    proxy_buffering off;

    location / {
        proxy_pass http://127.0.0.1:9000;
        # 必须原样透传 Host，否则 AWS SigV4 校验必报 SignatureDoesNotMatch
        proxy_set_header Host $http_host;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_http_version 1.1;
        proxy_read_timeout 600s;
        proxy_send_timeout 600s;
    }
}
```

---

## 本地编译单二进制

```bash
# Linux amd64 静态单二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o gdrive-s3 ./cmd/gdrive-s3

# Linux arm64 静态单二进制
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o gdrive-s3-arm64 ./cmd/gdrive-s3
```
