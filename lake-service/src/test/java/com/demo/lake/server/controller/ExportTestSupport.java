package com.demo.lake.server.controller;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.export.service.ExportApprovalService;

/**
 * 既有导出单测用的审批替身：关闭审批门控，保持这些用例只验证原有的查询/水印/审计行为。
 * 审批门控本身由 {@code ExportApprovalServiceTest} 与 {@code ExportApprovalControllerTest} 覆盖。
 */
final class ExportTestSupport {

    private ExportTestSupport() {
    }

    static ExportApprovalService noApproval() {
        LakeProperties properties = new LakeProperties();
        properties.getExport().setApprovalRequired(false);
        return new ExportApprovalService(null, null, properties, null);
    }
}
