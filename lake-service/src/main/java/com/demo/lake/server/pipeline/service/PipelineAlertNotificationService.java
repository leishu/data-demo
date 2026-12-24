package com.demo.lake.server.pipeline.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.pipeline.model.PipelineAlertView;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * 告警通知出口（P1）：配置了 webhook 就 POST JSON，未配置时只记录日志与告警历史。
 *
 * <p>通知失败不回滚告警事件，也不阻断评估：结果写回 {@code notify_status / notify_error}，
 * 页面能看见「这条告警有没有通知出去」。生产接入邮件 / IM 时只需替换这个出口，
 * 责任人路由与告警状态机不跟着改。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PipelineAlertNotificationService {

    private final LakeProperties properties;

    /** 通知结果：LOGGED（未配 webhook）/ SENT / FAILED。 */
    public record NotifyOutcome(String status, String error) {
    }

    public NotifyOutcome notify(PipelineAlertView alertView) {
        LakeProperties.Pipeline conf = properties.getPipeline();
        String webhookUrl = conf.getAlertWebhookUrl();
        if (webhookUrl == null || webhookUrl.isBlank()) {
            log.warn("管道告警 [{}] {} {} {}（owner={}）：{}",
                    alertView.severity(), alertView.source(), alertView.logicalDate(),
                    alertView.type(), alertView.owner(), alertView.message());
            return new NotifyOutcome("LOGGED", null);
        }
        try {
            int timeoutMs = Math.max(500, conf.getAlertWebhookTimeoutMs());
            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofMillis(timeoutMs))
                    .build();
            HttpRequest request = HttpRequest.newBuilder(URI.create(webhookUrl.trim()))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(payload(alertView)))
                    .build();
            HttpResponse<Void> response = client.send(request, HttpResponse.BodyHandlers.discarding());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                return new NotifyOutcome("SENT", null);
            }
            return new NotifyOutcome("FAILED", "webhook HTTP " + response.statusCode());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new NotifyOutcome("FAILED", "通知被中断");
        } catch (RuntimeException | java.io.IOException e) {
            return new NotifyOutcome("FAILED", e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
        }
    }

    private static String payload(PipelineAlertView alertView) {
        return "{"
                + "\"id\":\"" + escape(alertView.id()) + "\","
                + "\"type\":\"" + escape(alertView.type()) + "\","
                + "\"severity\":\"" + escape(alertView.severity()) + "\","
                + "\"source\":\"" + escape(alertView.source()) + "\","
                + "\"logicalDate\":\"" + escape(String.valueOf(alertView.logicalDate())) + "\","
                + "\"layer\":\"" + escape(alertView.layer()) + "\","
                + "\"owner\":\"" + escape(alertView.owner()) + "\","
                + "\"message\":\"" + escape(alertView.message()) + "\","
                + "\"detail\":\"" + escape(alertView.detail()) + "\""
                + "}";
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", " ")
                .replace("\r", " ");
    }
}
