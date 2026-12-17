package com.demo.lake.server.governance.service;

import com.demo.lake.common.governance.AssetDefinition;
import com.demo.lake.common.governance.GovernanceCatalog;
import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import org.springframework.stereotype.Service;

/**
 * 质量检查项 → 责任人：用 {@link QualityCheck#table()} 的<b>精确表名</b>查资产目录。
 *
 * <p>不能用 {@code source} 的层名（bronze/silver/gold）去猜表：一层多张表之后必崩，
 * 而且 G05 目录落地后 {@code GovernanceCatalog} 要降级成只留 gold——解析收在这一个类里，
 * 到时候只换数据源，指标与告警模板都不用动。</p>
 *
 * <p>查不到（未知检查项 / 目录缺项）返回 {@code -} 而不是抛异常：指标采集不能因为目录缺项挂掉。</p>
 */
@Service
public class QualityOwnerService {

    private static final String UNKNOWN_OWNER = "-";

    /** 该检查项对应资产的责任人；未知检查项或目录未登记时返回 {@code -} */
    public String ownerOf(String checkName) {
        QualityCheck check = checkName == null ? null : QualityChecks.get(checkName);
        if (check == null) {
            return UNKNOWN_OWNER;
        }
        AssetDefinition asset = GovernanceCatalog.get(check.table());
        if (asset == null || asset.getOwner() == null || asset.getOwner().isBlank()) {
            return UNKNOWN_OWNER;
        }
        return asset.getOwner();
    }
}
