package com.demo.lake.server.query.service;

import javax.imageio.ImageIO;
import java.awt.AWTError;
import java.awt.Color;
import java.awt.Font;
import java.awt.FontFormatException;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 * 生成导出水印的斜向平铺背景图（PNG，透明底 + 半透明灰字）。
 *
 * <p>工作表背景在 Excel/WPS 普通视图里会平铺显示、不随单元格内容滚动，是用户一眼能看到的
 * "水印"；页眉页脚和独立横幅行继续负责打印与数据区识别。图形环境或中文字体缺失时
 * 返回 {@code null} 或退回 ASCII 文案，不能让导出本身失败。</p>
 */
final class WatermarkBackground {

    private static final int WIDTH = 420;
    private static final int HEIGHT = 240;
    private static final float FONT_SIZE = 17f;
    private static final Color INK = new Color(0x55, 0x55, 0x55, 46);
    private static final String[] FONT_CANDIDATES = {
            "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
            "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
            "/usr/share/fonts/truetype/arphic/uming.ttc"
    };

    private WatermarkBackground() {
    }

    /** @return PNG 字节；无法渲染时返回 null */
    static byte[] render(ResultExportWriter.Watermark watermark) {
        try {
            BufferedImage image = new BufferedImage(WIDTH, HEIGHT, BufferedImage.TYPE_INT_ARGB);
            Graphics2D graphics = image.createGraphics();
            try {
                graphics.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
                graphics.setRenderingHint(RenderingHints.KEY_TEXT_ANTIALIASING,
                        RenderingHints.VALUE_TEXT_ANTIALIAS_ON);
                Font font = resolveFont();
                graphics.setFont(font);
                graphics.setColor(INK);
                graphics.rotate(Math.toRadians(-22), WIDTH / 2.0, HEIGHT / 2.0);
                List<String> lines = lines(watermark, font.canDisplay('内') && font.canDisplay('审'));
                int lineHeight = font.getSize() + 6;
                int startY = HEIGHT / 2 - (lines.size() - 1) * lineHeight / 2;
                for (int i = 0; i < lines.size(); i++) {
                    String line = lines.get(i);
                    int textWidth = graphics.getFontMetrics().stringWidth(line);
                    graphics.drawString(line, (WIDTH - textWidth) / 2, startY + i * lineHeight);
                }
            } finally {
                graphics.dispose();
            }
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            ImageIO.write(image, "png", output);
            return output.toByteArray();
        } catch (IOException | RuntimeException | AWTError e) {
            return null;
        }
    }

    private static List<String> lines(ResultExportWriter.Watermark watermark, boolean cjk) {
        String actor = empty(watermark.actor());
        String approver = empty(watermark.approver());
        String approvalId = empty(watermark.approvalId());
        String shortId = approvalId.length() > 8 ? approvalId.substring(0, 8) : approvalId;
        String exportedAt = empty(watermark.exportedAtUtc());
        if (cjk) {
            return List.of(
                    empty(watermark.notice()),
                    "导出人 " + actor + "  审批人 " + approver,
                    "审批单 " + shortId + "  " + exportedAt);
        }
        return List.of(
                "INTERNAL USE ONLY - DO NOT DISTRIBUTE",
                "exported by " + actor + " / approved by " + approver,
                "approval " + shortId + "  " + exportedAt);
    }

    private static Font resolveFont() {
        for (String path : FONT_CANDIDATES) {
            File file = new File(path);
            if (!file.isFile()) {
                continue;
            }
            try {
                for (Font candidate : Font.createFonts(file)) {
                    if (candidate.canDisplay('内') && candidate.canDisplay('审')) {
                        return candidate.deriveFont(Font.BOLD, FONT_SIZE);
                    }
                }
            } catch (IOException | FontFormatException ignored) {
                // 该字体文件不可用，继续尝试下一个候选
            }
        }
        return new Font("SansSerif", Font.BOLD, (int) FONT_SIZE);
    }

    private static String empty(String value) {
        return value == null ? "" : value;
    }
}
