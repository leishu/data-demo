package com.demo.lake.server.support;

import com.demo.lake.server.config.DateBindingConfig;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;

import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 日期请求参数的统一口径：空白省略、ISO 严格解析、非法映射 BATCH_KEY_INVALID。
 *
 * <p>改造前各 service 自己拿 String parse 并抛 BATCH_KEY_INVALID；改成 LocalDate 后解析前移到
 * 请求绑定层，这组测试守住当时的错误契约不回退。</p>
 */
class ApiDatesTest {

    @Test
    void 空白和null当省略() {
        assertNull(ApiDates.parse(null, "date"));
        assertNull(ApiDates.parse("", "date"));
        assertNull(ApiDates.parse("  ", "date"));
    }

    @Test
    void 合法ISO日期直接解析() {
        assertEquals(LocalDate.of(2026, 12, 8), ApiDates.parse("2026-12-08", "date"));
        assertEquals(LocalDate.of(2026, 12, 8), ApiDates.parse(" 2026-12-08 ", "from"));
    }

    @Test
    void 非法日期和注入串都映射BATCH_KEY_INVALID() {
        for (String bad : new String[]{"2026/12/08", "2026-13-40", "not-a-date", "2026-12-01' OR true --"}) {
            ApiException e = assertThrows(ApiException.class, () -> ApiDates.parse(bad, "date"));
            assertEquals(ErrorCode.BATCH_KEY_INVALID, e.code());
            assertEquals("date 必须是 YYYY-MM-DD: " + bad, e.getMessage());
        }
    }

    @Test
    void 必填日期空白也判非法() {
        ApiException e = assertThrows(ApiException.class, () -> ApiDates.parseRequired("  ", "date"));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, e.code());
    }

    @Test
    void Json反序列化器走同一口径且异常不被包装() {
        JsonMapper mapper = JsonMapper.builder()
                .addModule(new SimpleModule().addDeserializer(LocalDate.class,
                        new DateBindingConfig.StrictLocalDateDeserializer()))
                .build();

        assertEquals(LocalDate.of(2026, 12, 8), mapper.readValue("\"2026-12-08\"", LocalDate.class));
        assertNull(mapper.readValue("\"\"", LocalDate.class));

        ApiException e = assertThrows(ApiException.class,
                () -> mapper.readValue("\"2026-13-40\"", LocalDate.class));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, e.code());
        assertEquals("date 必须是 YYYY-MM-DD: 2026-13-40", e.getMessage());
    }
}
