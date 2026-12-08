package com.demo.lake.server.controller;

import com.demo.lake.server.exception.ErrorCode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 码表接口必须与枚举一一对应，且不把运维提示泄露出去。 */
class ErrorCatalogControllerTest {

    private final ErrorCatalogController controller = new ErrorCatalogController();

    @Test
    void 码表覆盖所有枚举且不重复() {
        List<ErrorCatalogController.ErrorCodeView> views = controller.list();

        assertEquals(ErrorCode.values().length, views.size());
        assertEquals(views.size(), views.stream().map(ErrorCatalogController.ErrorCodeView::code).distinct().count());
        for (ErrorCode code : ErrorCode.values()) {
            ErrorCatalogController.ErrorCodeView view = views.stream()
                    .filter(candidate -> candidate.code().equals(code.name()))
                    .findFirst().orElseThrow();
            assertEquals(code.status().value(), view.status(), code.name());
            assertEquals(code.message(), view.message(), code.name());
            assertEquals(code.hint(), view.hint(), code.name());
            assertFalse(view.message().contains("bin/"), code.name());
        }
    }

    @Test
    void 前端本地伪码不在服务端码表里() {
        assertTrue(controller.list().stream()
                .noneMatch(view -> view.code().equals("CLIENT_NETWORK")));
    }
}
