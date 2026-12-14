package com.demo.lake.server.config;

import com.demo.lake.server.support.ApiDates;
import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.format.FormatterRegistry;
import org.springframework.web.reactive.config.WebFluxConfigurer;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.deser.std.StdScalarDeserializer;
import tools.jackson.databind.module.SimpleModule;

import java.time.LocalDate;

/**
 * 日期请求参数的绑定规则：{@code String → LocalDate} 统一走 {@link ApiDates}。
 *
 * <p>两条入口都要覆盖，否则同一个 LocalDate 字段在不同位置会有两套错误码：</p>
 * <ul>
 *   <li>JSON body（{@code @RequestBody}）：Jackson 3 反序列化器；</li>
 *   <li>path / query（{@code @PathVariable} / {@code @RequestParam}）：WebFlux 的 {@link FormatterRegistry} 转换器。</li>
 * </ul>
 *
 * <p>两者都把非法日期抛成 {@code ApiException(BATCH_KEY_INVALID)}——Jackson 3 对反序列化器抛出的
 * RuntimeException 不做包装（实测 cause 链直达原异常），WebFlux 的转换失败若被框架包装，
 * ErrorMapper 会沿 cause 链优先取领域异常，对外错误码始终是 BATCH_KEY_INVALID。</p>
 */
@Configuration
public class DateBindingConfig implements WebFluxConfigurer {

    /** body 字段：空白 → null（上层派生缺省），非法 → BATCH_KEY_INVALID */
    @Bean
    JsonMapperBuilderCustomizer localDateJsonCustomizer() {
        return builder -> builder.addModule(new SimpleModule()
                .addDeserializer(LocalDate.class, new StrictLocalDateDeserializer()));
    }

    /** path / query 参数：与 body 同一口径 */
    @Override
    public void addFormatters(FormatterRegistry registry) {
        registry.addConverter(String.class, LocalDate.class,
                source -> ApiDates.parse(source, "date"));
    }

    public static final class StrictLocalDateDeserializer extends StdScalarDeserializer<LocalDate> {

        public StrictLocalDateDeserializer() {
            super(LocalDate.class);
        }

        @Override
        public LocalDate deserialize(JsonParser parser, DeserializationContext context) {
            String raw = parser.getString();
            // 字段名叫 "date" 只要文案正确即可；body 各字段都沿用同一句 "date 必须是 YYYY-MM-DD"
            return ApiDates.parse(raw, "date");
        }
    }
}
