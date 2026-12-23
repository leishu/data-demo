package com.demo.lake.common.sql;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 参数化查询模板渲染器：只把白名单参数按类型安全替换成 SQL 字面量。
 *
 * <p>安全边界：</p>
 * <ul>
 *   <li>模板里出现的 {@code ${name}} 必须在目录里声明，或为内置的 catalog / database；</li>
 *   <li>调用方传了模板没声明的参数一律拒绝，避免「先收下再悄悄拼接」；</li>
 *   <li>DATE 渲染为 {@code DATE 'yyyy-MM-dd'}，STRING 转义单引号后渲染为 {@code '...'}，
 *       NUMBER 只接受整数字面量并按参数声明检查闭区间范围；任何值都不会被当作 SQL 片段拼进模板。</li>
 * </ul>
 */
public final class QueryTemplateRenderer {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}");
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final Pattern NUMBER_LITERAL = Pattern.compile("-?\\d{1,18}");
    private static final int MAX_STRING_LENGTH = 200;

    private QueryTemplateRenderer() {
    }

    /**
     * 渲染模板 SQL。
     *
     * @param template      模板定义
     * @param params        调用方传入的参数值（只允许模板声明的参数名）
     * @param catalog       目录名（服务端配置注入）
     * @param database      库名（服务端配置注入）
     * @return 已替换全部占位符的只读 SQL
     * @throws IllegalArgumentException 参数缺失、非法或模板含未声明变量
     */
    public static String render(
            QueryTemplate template,
            Map<String, String> params,
            String catalog,
            String database) {
        if (template == null) {
            throw new IllegalArgumentException("模板不能为空");
        }
        String safeCatalog = identifier(catalog, "catalog");
        String safeDatabase = identifier(database, "database");
        Map<String, QueryTemplateParam> declared = new LinkedHashMap<>();
        for (QueryTemplateParam param : template.params()) {
            declared.put(param.name(), param);
        }
        Map<String, String> provided = params == null ? Map.of() : params;
        Set<String> unknown = new LinkedHashSet<>();
        for (String name : provided.keySet()) {
            if (!declared.containsKey(name)) {
                unknown.add(String.valueOf(name));
            }
        }
        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException("未知模板参数: " + String.join(", ", unknown));
        }
        String sqlTemplate = SqlScript.readResource(template.sqlResource());
        Matcher matcher = PLACEHOLDER.matcher(sqlTemplate);
        StringBuilder out = new StringBuilder(sqlTemplate.length());
        while (matcher.find()) {
            String name = matcher.group(1);
            String replacement;
            if (QueryTemplateCatalog.BUILT_IN_CATALOG.equals(name)) {
                replacement = safeCatalog;
            } else if (QueryTemplateCatalog.BUILT_IN_DATABASE.equals(name)) {
                replacement = safeDatabase;
            } else {
                QueryTemplateParam param = declared.get(name);
                if (param == null) {
                    throw new IllegalArgumentException("模板含未声明变量: " + name);
                }
                replacement = literal(param, provided.get(name));
            }
            matcher.appendReplacement(out, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(out);
        return out.toString();
    }

    /** 模板里所有占位符名字（测试/守卫用）：不解析模板内容，只做词法扫描 */
    public static Set<String> placeholders(String sqlTemplate) {
        Set<String> names = new LinkedHashSet<>();
        Matcher matcher = PLACEHOLDER.matcher(sqlTemplate);
        while (matcher.find()) {
            names.add(matcher.group(1));
        }
        return names;
    }

    private static String literal(QueryTemplateParam param, String rawValue) {
        String value = rawValue == null ? "" : rawValue.trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("缺少模板参数: " + param.name());
        }
        return switch (param.type()) {
            case DATE -> dateLiteral(param.name(), value);
            case STRING -> stringLiteral(param.name(), rawValue);
            case NUMBER -> numberLiteral(param, value);
        };
    }

    private static String dateLiteral(String name, String value) {
        try {
            // 严格按 ISO 本地日期解析：yyyy-MM-dd，不接受时间/时区/多余字符
            LocalDate date = LocalDate.parse(value);
            return "DATE '" + date + "'";
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("模板参数 " + name + " 必须是 yyyy-MM-dd 日期");
        }
    }

    private static String stringLiteral(String name, String rawValue) {
        if (rawValue == null) {
            throw new IllegalArgumentException("缺少模板参数: " + name);
        }
        if (rawValue.length() > MAX_STRING_LENGTH) {
            throw new IllegalArgumentException("模板参数 " + name + " 超过最大长度 " + MAX_STRING_LENGTH);
        }
        for (int i = 0; i < rawValue.length(); i++) {
            if (Character.isISOControl(rawValue.charAt(i))) {
                throw new IllegalArgumentException("模板参数 " + name + " 含非法控制字符");
            }
        }
        return "'" + rawValue.replace("'", "''") + "'";
    }

    private static String numberLiteral(
            QueryTemplateParam param,
            String value) {
        String name = param.name();
        if (!NUMBER_LITERAL.matcher(value).matches()) {
            throw new IllegalArgumentException("模板参数 " + name + " 必须是整数");
        }
        long parsed;
        try {
            parsed = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("模板参数 " + name + " 必须是整数");
        }
        if (param.minValue() != null && parsed < param.minValue()) {
            throw new IllegalArgumentException(
                    "模板参数 " + name + " 不能小于 " + param.minValue());
        }
        if (param.maxValue() != null && parsed > param.maxValue()) {
            throw new IllegalArgumentException(
                    "模板参数 " + name + " 不能大于 " + param.maxValue());
        }
        return Long.toString(parsed);
    }

    private static String identifier(String raw, String name) {
        if (raw == null || !IDENTIFIER.matcher(raw).matches()) {
            throw new IllegalArgumentException("非法标识符: " + name + "=" + raw);
        }
        return raw;
    }
}
