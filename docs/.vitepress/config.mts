import { defineConfig } from "vitepress";
import { withMermaid } from "vitepress-plugin-mermaid";

export default withMermaid(
  defineConfig({
    base: "/SpiderPro/",
    lang: "zh-CN",
    title: "SpiderPro",
    description: "开源零信任分布式爬虫部署、调度、遥测与企业级运维平台官方文档",
    lastUpdated: true,
    cleanUrls: false,
    ignoreDeadLinks: true,
    rewrites: {
      "guide/README.md": "guide/index.md",
    },
    markdown: {
      lineNumbers: false,
    },
    themeConfig: {
      siteTitle: "SpiderPro 文档中心",
      search: {
        provider: "local",
        options: {
          translations: {
            button: {
              buttonText: "搜索文档",
              buttonAriaLabel: "搜索文档",
            },
            modal: {
              noResultsText: "未找到相关内容",
              resetButtonTitle: "清除查询条件",
              footer: {
                selectText: "选择",
                navigateText: "切换",
                closeText: "关闭",
              },
            },
          },
        },
      },
      nav: [
        { text: "首页", link: "/" },
        { text: "使用手册", link: "/guide/" },
        { text: "一键部署", link: "/guide/02-install" },
        { text: "分布式环境", link: "/guide/06-virtual-env" },
        { text: "遥测 SDK", link: "/guide/10-telemetry-sdk" },
        { text: "运维速查", link: "/CRAWLER_ONBOARDING_AND_OPS" },
        { text: "FAQ", link: "/guide/16-ops-upgrade-faq" },
      ],
      sidebar: [
        {
          text: "入门与快速部署",
          collapsed: false,
          items: [
            { text: "文档中心总览", link: "/guide/" },
            { text: "01 产品介绍与系统架构", link: "/guide/01-introduce" },
            { text: "02 快速安装与一键部署", link: "/guide/02-install" },
            { text: "03 监控大盘与系统总览", link: "/guide/03-dashboard" },
          ],
        },
        {
          text: "核心资产与分布式运行时",
          collapsed: false,
          items: [
            { text: "04 分布式工作节点管理", link: "/guide/04-nodes" },
            { text: "05 项目管理与不可变发布", link: "/guide/05-projects" },
            { text: "06 虚拟环境管理（含分布式）", link: "/guide/06-virtual-env" },
            { text: "07 Python 与浏览器 Profile", link: "/guide/07-python-browser" },
          ],
        },
        {
          text: "任务调度、编排与开发接入",
          collapsed: false,
          items: [
            { text: "08 任务管理、调度与自动补采", link: "/guide/08-tasks-schedules" },
            { text: "09 可视化流程编排 (DAG & Webhook)", link: "/guide/09-workflow" },
            { text: "10 爬虫代码接入与遥测 SDK", link: "/guide/10-telemetry-sdk" },
          ],
        },
        {
          text: "监控、告警、文件与 AI",
          collapsed: false,
          items: [
            { text: "11 实时日志与采集指标", link: "/guide/11-logs-metrics" },
            { text: "12 告警守卫与多渠道通知", link: "/guide/12-alerts-notifications" },
            { text: "13 持久化文件与产物归档", link: "/guide/13-persistent-files" },
            { text: "14 AI 运维副驾驶与机器人", link: "/guide/14-ai-assistant" },
          ],
        },
        {
          text: "安全治理、灾备与排障",
          collapsed: false,
          items: [
            { text: "15 多用户认证、RBAC 与审计", link: "/guide/15-access-audit" },
            { text: "16 系统设置、灾备演练与 FAQ", link: "/guide/16-ops-upgrade-faq" },
            { text: "一页式业务接入与运维速查", link: "/CRAWLER_ONBOARDING_AND_OPS" },
          ],
        },
      ],
      outline: {
        level: [2, 3],
        label: "此页内容",
      },
      docFooter: {
        prev: "上一页",
        next: "下一页",
      },
      editLink: {
        pattern: "https://github.com/summer12433/SpiderPro/edit/main/docs/:path",
        text: "在 GitHub 上编辑此页",
      },
      lastUpdated: {
        text: "最后更新于",
      },
      socialLinks: [
        { icon: "github", link: "https://github.com/summer12433/SpiderPro" },
      ],
      footer: {
        message: "基于 MIT 开源协议发布",
        copyright: "Copyright © 2026 SpiderPro Contributors",
      },
    },
    mermaid: {},
  })
);
