package com.demo.lake.server.support;

import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;

import java.net.InetSocketAddress;
import java.security.Principal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** 控制器与访问日志共用的身份提取收口测试：匿名兜底、地址兜底、正常取值。 */
class ClientIdentityTest {

    @Test
    void actorFallsBackToAnonymousWhenPrincipalMissing() {
        assertEquals("anonymous", ClientIdentity.actor(null));
        assertEquals("anonymous", ClientIdentity.actor((Principal) () -> null));
    }

    @Test
    void actorUsesPrincipalName() {
        assertEquals("operator", ClientIdentity.actor((Principal) () -> "operator"));
    }

    @Test
    void clientIpFallsBackToNullWhenAddressMissing() {
        assertNull(ClientIdentity.clientIp(null));
        assertNull(ClientIdentity.clientIp(MockServerHttpRequest.get("/api/query")
                .remoteAddress(InetSocketAddress.createUnresolved("localhost", 8080))
                .build()));
    }

    @Test
    void clientIpExtractsHostAddress() {
        assertEquals("127.0.0.1", ClientIdentity.clientIp(MockServerHttpRequest.get("/api/query")
                .remoteAddress(new InetSocketAddress("127.0.0.1", 8080))
                .build()));
    }

    @Test
    void clientAddressFallsBackToDashWhenRequestMissing() {
        assertEquals("-", ClientIdentity.clientAddress(null));
    }

    @Test
    void clientAddressUsesHostStringWhenAddressUnresolved() {
        assertEquals("localhost", ClientIdentity.clientAddress(MockServerHttpRequest.get("/api/query")
                .remoteAddress(InetSocketAddress.createUnresolved("localhost", 8080))
                .build()));
    }

    @Test
    void clientAddressExtractsHostAddress() {
        assertEquals("127.0.0.1", ClientIdentity.clientAddress(MockServerHttpRequest.get("/api/query")
                .remoteAddress(new InetSocketAddress("127.0.0.1", 8080))
                .build()));
    }
}
