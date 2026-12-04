# ADR-005 独立的受保护 Management 监听

## 背景

Runtime 的游戏接口承载玩家权限，Management 读取可包含跨玩家的实体、拓扑、诊断和 Trace。生产管理需要清晰的信任边界以及独立的证书和主体凭据。

## 决策

在 Runtime 的独立 Management 监听器实现 TLS、可选的客户端证书校验、按角色和 World 鉴权、审计以及资源限制。生产监听需由启动参数显式启用。访问文件保存随机 Bearer 凭据的 SHA-256 摘要，程序化客户端读取自己的凭据文件并绑定到单一 HTTPS Origin。mTLS 验证交换数据的客户端，Bearer 主体确定应用层授权。

服务端默认采用只读路由清单。认证成功后核对操作权限与实际 Runtime 的 World、Space 和实例。查看诊断和 Trace 分别授权。审计使用稳定操作名、主体、World 和 HTTP 状态，接入生产日志收集时保持这些结构化字段。

## 影响与范围

本地默认入口沿用 loopback 和同源控制。受保护入口使用同一 v1 Management API，添加认证、权限及限流错误语义。已验客户端为 wfctl 和独立 Go 客户端。Studio 登录、连接级凭据隔离及受控管理写入有各自的验收。
