---
layout: home

hero:
  name: SpiderPro
  text: 零信任分布式爬虫调度与运维平台
  tagline: Python FastAPI 主控 + PostgreSQL 17 只追加账本 + Redis 7 Streams + Go mTLS 运行时，3 分钟一键部署，专为 7×24 无人值守生产采集打造。
  actions:
    - theme: brand
      text: 3 分钟一键部署 →
      link: /guide/02-install
    - theme: alt
      text: 浏览 17 章完整手册
      link: /guide/
    - theme: alt
      text: GitHub 仓库
      link: https://github.com/summer12433/SpiderPro

features:
  - icon: 🛡️
    title: 零信任出站 mTLS 架构
    details: Worker 仅主动出站连接 Master 单端口（:443 / :18443），PostgreSQL 17 与独立 Redis 7 封闭在内部隔离网络，零对外暴露。
  - icon: ⏱️
    title: 24 小时超长任务与零丢单派发
    details: Outbox + 租约围栏 + 持久化 ACK + 单槽位 pacedOfferLoop 杜绝 WORKER_AGENT_BUSY；每 30s 最小权限自动续约支持最长 86400s 采集。
  - icon: 🐍
    title: 分布式 Python / Node 虚拟环境
    details: 跨 Linux / Windows / Docker 节点批量创建与同步 venv、pip/npm 依赖管理、多镜像源测速切换、Web Shell 与隔离验证一键回收。
  - icon: 📦
    title: 不可变版本发布与一键回滚
    details: Go project-cache 拦截 ZIP 炸弹与路径穿越并按 SHA-256 固化版本；支持 ZIP / Git / 在线编辑发版、指针回滚与 Cron 自动切版。
  - icon: 📊
    title: 零依赖遥测 SDK 与自动补采
    details: SpiderProReporter 分离业务无数据与技术失败，驱动 2.5s 实时进度条、原生 SVG 趋势图、硬保护 checkpoints/ 与 --no-fresh 局部故障自动补采。
  - icon: 💾
    title: 企业级安全治理与自动化灾备
    details: 默认强制登录 + HTTP→HTTPS 308 + 三组 RBAC 隔离 + 防膨胀联合审计 + 每日 PG17 备份 + 每周 --network none 隔离恢复演练与企微晨报。
---
