import { createRouter, createWebHashHistory } from 'vue-router'

import QueryView from './views/QueryView.vue'
import TablesView from './views/TablesView.vue'
import JobsView from './views/JobsView.vue'
import SemanticView from './views/SemanticView.vue'
import ReportView from './views/ReportView.vue'
import AuditView from './views/AuditView.vue'
import PipelineView from './views/PipelineView.vue'
import GovernanceView from './views/GovernanceView.vue'
import OverviewView from './views/OverviewView.vue'
import ComplianceReportView from './views/ComplianceReportView.vue'
import ExportApprovalView from './views/ExportApprovalView.vue'
import ConfigView from './views/ConfigView.vue'

// hash 模式：被 Spring Boot 当静态资源托管时不需要服务端做 history fallback
const router = createRouter({
  history: createWebHashHistory(),
  routes: [
    { path: '/', redirect: '/query' },
    {
      path: '/query',
      name: 'query',
      component: QueryView,
      meta: { title: '查询台', subtitle: '走 Trino 执行只读 SQL，结果直接看' }
    },
    {
      path: '/tables',
      name: 'tables',
      component: TablesView,
      meta: { title: '表浏览', subtitle: 'Iceberg 三层表的清单与采样预览' }
    },
    {
      path: '/jobs',
      name: 'jobs',
      component: JobsView,
      meta: { title: '批作业', subtitle: '触发 Spark 作业，跟踪状态与日志尾部' }
    },
    {
      path: '/semantics',
      name: 'semantics',
      component: SemanticView,
      meta: { title: '指标语义', subtitle: '受控口径查询，可预览 Trino / Spark 两种方言 SQL' }
    },
    {
      path: '/reports',
      name: 'reports',
      component: ReportView,
      meta: { title: '经营报表', subtitle: '按业务日看 GMV / 净收入 / 退款率趋势、商户与品类排行' }
    },
    {
      path: '/audit',
      name: 'audit',
      component: AuditView,
      meta: { title: '审计', subtitle: '最近事件与查询原文保险箱（原文读取需 AUDITOR 角色）' }
    },
    {
      path: '/pipeline',
      name: 'pipeline',
      component: PipelineView,
      meta: { title: '数据到达与处理监控', subtitle: '按业务日看上游到达、四层处理与对账缺口' }
    },
    {
      path: '/compliance-report',
      name: 'compliance-report',
      component: ComplianceReportView,
      meta: { title: '合规报告', subtitle: '按 UTC 时间窗导出审计事件、链校验结果与原文访问记录（需 AUDITOR）' }
    },
    {
      path: '/overview',
      name: 'overview',
      component: OverviewView,
      meta: { title: '治理总览', subtitle: '资产健康度、质量失败、保留超期与审计异常的单一汇总视图' }
    },
    {
      path: '/governance',
      name: 'governance',
      component: GovernanceView,
      meta: { title: '数据治理', subtitle: '质量检查失败项、证据与运行溯源，以及表级治理档案' }
    },
    {
      path: '/export-approvals',
      name: 'export-approvals',
      component: ExportApprovalView,
      meta: { title: '导出审批', subtitle: 'PRD Q7：二次审批与带水印的一次性导出' }
    },
    {
      path: '/config',
      name: 'config',
      component: ConfigView,
      meta: { title: '配置', subtitle: '服务实际生效的 catalog / 仓库 / 查询参数' }
    },
    { path: '/:pathMatch(.*)*', redirect: '/query' }
  ]
})

export default router
