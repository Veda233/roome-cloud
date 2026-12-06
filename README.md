# ROOME 私有云 V0.2（联调版）
室友小易 XY-1 原厂固件的局域网替代服务。协议参考 https://reimu.moe/2021/08/28/Roome-XY-1/ 和 https://reimu.moe/2021/09/04/Roome-XY-2/ 。

集成 CoreDNS、HTTPS 443、TCP 9898、网页 28688；DNS 53 TCP/UDP。原厂认证与控制协议仍待真实设备联调，心跳确认未实现。不要开放公网：旧 TLS 和网页控制没有生产级身份认证。

## 部署
配置 compose.yaml 中的独立 IP、设备 IP、父网卡、子网和网关，确保独立 IP 不在 DHCP 自动分配范围内。运行 docker compose pull 和 docker compose up -d。网页使用容器 IP 的 28688 端口。macvlan 默认隔离宿主机，需从其他局域网设备测试。

已有 V0.1 与独立 DNS 的用户：先确认 GHCR 镜像能够 pull，备份 compose 文件，替换为新版 compose 文件，执行 docker compose up -d（不要使用 down -v），保留旧 DNS 直到新版验证通过。将小易 DNS 改成 ROOME_IP，测试两个域名均解析到 ROOME_IP。DHCP 覆盖 DNS 的持久化方案仍待验证。完成后才删除旧 DNS 容器。

## 当前限制
认证响应、JSON 控制消息沿用 V0.1，实机尚未验证。控制成功仅表示消息已发送。不要在域名接管前启动原厂应用。不要提交设备密码、证书私钥或日志。
