# Java + Netty 代理网络请求（源码）

基于 **Java 22 + Netty 4 + Spring Boot 3** 实现的网络代理，支持 **HTTPS 远程代理、HTTPS 代理链、WebSocket 代理链（CDN 加速）** 三种模式，并提供 Console、JavaFX GUI、Android 三种客户端。

> 一个代理最重要的是稳定，其次是速度。但我想说：请嚣张一点，稳和快我都要。

## 功能特性

- **三种代理模式**：HTTPS 远程代理（无需客户端）、HTTPS 代理链、WebSocket 代理链（可接任意厂商 CDN）
- **SNI 多证书**：服务端可同时加载多个 JKS 证书并按访问域名自动匹配，方便在使用多个 CDN 加速域名时切换；域名未匹配时回落到默认证书
- **静态伪装网站**：服务端可同时部署一个静态网站，用于应对流量嗅探、提高隐蔽性
- **Windows 代理自动配置**：客户端启动时可自动修改系统代理（效果等同于手动设置 WiFi 代理）
- **白名单直连**：GUI 客户端支持配置白名单，命中白名单的域名不经过代理、直接连接
- **多端客户端**：控制台、JavaFX 桌面端、Android 端（基于 VpnService 生效，暂不支持 iOS）

## 技术栈

| 组件 | 说明 |
| --- | --- |
| JDK 22 / Spring Boot 3.3.0 | 基础运行环境 |
| Netty 4.1.99 | 代理服务端与客户端的网络层 |
| JavaFX 22 | 桌面 GUI 客户端 |
| FastJSON 2 / BouncyCastle | WebSocket 帧内请求元数据序列化、证书相关处理 |
| Maven / Gradle | Java 模块使用 Maven 构建，Android 客户端使用 Gradle |

## 项目结构

| 模块 | 说明 |
| --- | --- |
| `common` | 公共实体、枚举与 WebSocket 工具类 |
| `server` | 代理服务端，含静态伪装网站服务 |
| `client_console` | 控制台代理客户端 |
| `client_gui` | JavaFX 图形化代理客户端 |
| `client_android` | Android 代理客户端（独立 Gradle 工程） |
| `test` | 测试模块 |

## 部署前准备

1. **域名**：无论是 CDN 还是 HTTPS 都需要域名
2. **SSL 证书**：HTTPS / WSS 必备，目前服务端仅支持 **JKS** 格式证书
3. **CDN**（可选）：想要 CDN 线路加速时，需要在 CDN 厂商处配置证书、回源域名等；目前只支持 WebSocket 方式走 CDN
4. **一台海外服务器**：自动化脚本会自行安装 JDK 22

## 三种代理模式

### 模式一：HTTPS 远程代理（直连）

```text
client(WiFi/VPN) <-- TCP/HTTP(S) --> proxyServer <-- TCP --> targetServer
```

- **原理**：设备把代理直接指向服务端地址和端口，以 HTTPS 代理（CONNECT）方式建立隧道后透传数据流，服务端需开启 SSL 监听并配置证书
- **优点**：简单快捷，不需要额外安装代理客户端软件
- **缺点**：部分设备不支持 HTTPS 代理，只能设置 `IP/域名 + 端口`，无法填写 `https://域名 + 端口`
- **注意**：不建议在服务器上额外开放明文 HTTP 代理来兼容老设备，裸奔容易被封服务器，流量也容易被监控和拦截
- **限制**：该模式只对 CONNECT（HTTPS）隧道生效；直接访问代理端口、或非代理方式的普通 HTTP 请求，会被服务端当作访问伪装网站处理

### 模式二：HTTPS 代理链

```text
client(WiFi/VPN) <-- TCP/HTTP --> proxyClient <-- HTTPS --> proxyServer <-- TCP --> targetServer
```

- **原理**：本地启动代理客户端，设备把代理指向客户端，由客户端以 HTTPS 方式转发到服务端
- **优点**：
  - 解决设备不支持 HTTPS 代理的问题
  - 客户端通过 SSL 证书校验连接服务端，安全性更高
  - 控制台客户端监听所有网卡，同一局域网内的设备可以用 `IP + 端口` 方式指向它，实现局域网共享代理（GUI 客户端仅监听 `127.0.0.1`，只供本机使用）
- **缺点**：不支持 CDN；如果服务器线路不友好，大数据量传输会比较慢

### 模式三：WebSocket 代理链（CDN 加速）

```text
client(WiFi/VPN) <-- TCP/HTTP --> proxyClient <-- WSS --> CDN <-- WSS --> proxyServer <-- TCP --> targetServer
```

- **原理**：客户端与服务端之间通过 WebSocket 建立帧传输通道，把 HTTPS 加密的 TCP 流封装进 WebSocket 帧中透传，支持任意厂商 CDN；通道带心跳保活（写空闲 30 秒发送 Ping，读空闲 60 秒断开）
- **多路复用（可选）**：GUI 客户端在「代理配置」界面开启「WebSocket 多路复用」开关（对应配置 `muxEnabled=true`）后，客户端只建立 1 条长连 WSS，通过带 `streamId` 的二进制帧在同一连接上承载多条隧道（`/websocket/mux`），不再为每个本地连接做一次 TLS + WebSocket 握手；每条隧道仍对应服务端一条目标 TCP 连接
- **优点**：
  - 借助 CDN 优质线路传输数据，选对 CDN 厂商后速度提升明显
  - 内层 TLS 流封装在 WebSocket 帧里透传，避免传统 HTTPS 代理被 CDN 截断 SSL 握手、解密请求导致隧道中断的问题
  - 多路复用模式下握手次数从“每连接一次”降为“每会话一次”，高并发时 CPU 和首包延迟明显降低
  - 同样支持局域网共享代理（控制台客户端）
- **缺点**：
  - 逻辑更复杂，可能存在未知 bug，需要重点关注并发性能
  - 多路复用通道断线会同时断开其承载的所有隧道（客户端不做流迁移，由浏览器重试）
  - 多路复用目前仅 GUI 客户端支持，且需要服务端同步升级（旧版服务端没有 `/websocket/mux` 路径）

### 模式对比

| 模式 | 需要客户端 | 支持 CDN | 局域网共享 | 适用场景 |
| --- | :---: | :---: | :---: | --- |
| HTTPS 远程代理 | 否 | 否 | 设备直连服务端 | 临时使用、设备支持 HTTPS 代理 |
| HTTPS 代理链 | 是 | 否 | 控制台客户端支持 | 设备不支持 HTTPS 代理、服务器线路尚可 |
| WebSocket 代理链 | 是 | 是 | 控制台客户端支持 | 需要 CDN 加速、对线路质量有要求 |

## 快速开始

### 1. 服务端一键部署

服务器上执行在线安装脚本，脚本会自动下载部署脚本、服务端程序包和 JDK 22：

```bash
curl -s https://raw.githubusercontent.com/wq0angle/proxy_netty/master/proxy-install.sh | bash
```

在线脚本执行完会提示：重新加载环境变量后，使用本地脚本继续安装：

```bash
source ~/.bashrc
proxy install
```

`proxy install` 会交互式引导完成服务端配置（监听端口、伪装网站端口、是否启用 SSL、JKS 证书目录、证书文件名与密码、SNI 回落证书等）。

之后使用 `proxy` 命令维护服务：

| 命令 | 说明 |
| --- | --- |
| `proxy install` | 安装 / 重新配置服务端（交互式生成配置文件） |
| `proxy update` | 从 GitHub 更新部署脚本 |
| `proxy start` | 启动代理服务 |
| `proxy stop` | 停止代理服务 |
| `proxy status` | 查看服务运行日志 |

### 2. 客户端配置与启动

- **控制台客户端**：把 `proxy-client.properties` 放在程序工作目录，运行 `client_console` 启动；监听所有网卡，可供局域网设备共享
- **GUI 客户端**：运行 `client_gui`，在界面中填写配置并启动（配置保存在程序目录的 `proxy_windows_config.txt`）；仅监听 `127.0.0.1`，支持白名单直连
- **Android 客户端**：使用 Gradle 构建 `client_android` 并安装，通过 VpnService 把系统代理指向本地客户端端口

使用 CDN + WebSocket 模式时，客户端 `remote.host` 填 CDN 加速域名，`remote.port` 填 `443`，`ssl.request.enabled = true`，`proxy.type = websocket`。

## 配置说明

### 服务端 `proxy-server.properties`

| 配置项 | 说明 |
| --- | --- |
| `server.port` | 代理服务监听端口（启用 SSL 时通常为 443） |
| `ssl.listener.enabled` | 是否启用 SSL 监听 |
| `website.directory` | 静态伪装网站资源目录 |
| `website.port` | 静态伪装网站端口（默认仅监听 `127.0.0.1`） |
| `ssl.jks.path` | JKS 证书所在目录 |
| `ssl.jks.file.password` | 证书配置，格式 `证书文件名:密码`，多个证书用英文逗号分隔（SNI 多域名） |
| `sin.default.file` | SNI 未匹配到域名时回落的默认证书文件名 |
| `channel.idle.timeout.seconds` | 连接空闲超时秒数（默认 1800，`0` 表示不启用），超时自动关闭空闲连接，防止半开连接堆积 |

启动时通过 VM 参数 `-Dconfig.dir=<配置目录>` 指定 `proxy-server.properties` 所在目录。

### 客户端 `proxy-client.properties`

| 配置项 | 说明 |
| --- | --- |
| `remote.host` | 远程服务端域名或 IP（走 CDN 时填 CDN 加速域名） |
| `remote.port` | 远程服务端端口（HTTPS / WSS 一般为 443） |
| `local.port` | 本地代理监听端口，设备 / 局域网把代理指向该端口 |
| `ssl.request.enabled` | 连接服务端是否启用 SSL；`true` 时为 HTTPS / WSS |
| `proxy.type` | 代理类型：`http`（HTTPS 代理链）、`websocket`（WebSocket 代理链） |
| `windows.proxy.enabled` | 启动时是否自动设置 Windows 系统代理（指向 `127.0.0.1:local.port`） |

GUI 客户端额外支持白名单配置（`whiteAddress`），多个域名用英文分号分隔、支持 `*` 通配；命中白名单的域名会直连、不经过代理。

GUI 客户端在「代理配置」界面提供「WebSocket 多路复用」开关（仅代理请求类型为 WEBSOCKET 时可操作），对应配置文件 `proxy_windows_config.txt` 中的 `muxEnabled`（默认 `false`）；该选项需要服务端为支持 `/websocket/mux` 的新版本。

## 本地构建

```bash
# 需要 JDK 22
mvn clean package -DskipTests
```

服务端通过 `-Dconfig.dir` 指定配置目录启动；客户端在程序工作目录读取配置文件。

## 关于速度

通过 CDN + WebSocket 方式代理，速度提升通常比较明显，因为 CDN 线路对请求速度的提升很直观。但也不是绝对的：直连 HTTPS、WebSocket 都可能很快，也都可能很慢，取决于当地网络接入运营商的线路。可以多尝试几家 CDN 厂商，选择自己满意的那家，速度可能会嘎嘎快。

## 已知限制 / TODO

- WebSocket 多路复用模式已实现（`/websocket/mux`），默认关闭；开启后单条 WS 断线会断开其所有隧道，暂不支持流迁移重连
- 多路复用单流待发数据上限 256KB，超限会重置该流，避免慢速连接拖垮整条复用通道
- 客户端暂不支持 iOS
- 部分设备不支持 HTTPS 代理，只能使用客户端模式
- WebSocket 模式逻辑复杂，可能存在未知 bug，并发性能仍需要持续验证
- 普通 HTTP 请求体上限为 16MB（CONNECT / HTTPS 隧道流量不受影响）

## 安全说明

- 服务端目前没有访问认证（无密码 / Token 校验），知道地址和端口的人都可以把它当作代理使用。建议通过防火墙 / 安全组限制来源 IP，不要公开传播服务端地址
- `ssl.listener.enabled = false` 时服务端以明文对外提供代理，流量可被监控和拦截，只建议本地调试时使用

## 免责声明

本项目仅供学习与合法用途，请遵守当地法律法规与服务提供商条款。
