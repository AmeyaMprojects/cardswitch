package dev.cardswitch.vault;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

import javax.security.auth.x500.X500Principal;
import java.security.cert.X509Certificate;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TokenControllerTest {
    private final TokenService service = mock(TokenService.class);
    private final TokenController controller = new TokenController(service, Set.of("gateway"), Set.of("issuer-connector"));

    private static MockHttpServletRequest from(String subject) {
        MockHttpServletRequest req = new MockHttpServletRequest();
        if (subject != null) {
            X509Certificate cert = mock(X509Certificate.class);
            when(cert.getSubjectX500Principal()).thenReturn(new X500Principal(subject));
            req.setAttribute("jakarta.servlet.request.X509Certificate", new X509Certificate[]{cert});
        }
        return req;
    }

    private void assertForbidden(MockHttpServletRequest req) {
        var e = assertThrows(ResponseStatusException.class, () -> controller.detokenize("tok", req));
        assertEquals(403, e.getStatusCode().value());
        verifyNoInteractions(service);
    }

    @Test
    void onlyTheIssuerConnectorGetsThePan() {
        when(service.detokenize("tok")).thenReturn(Optional.of("4111111111111111"));
        assertEquals("4111111111111111", controller.detokenize("tok", from("CN=issuer-connector")).pan());
    }

    @Test
    void gatewayMayNotDetokenize() {
        assertForbidden(from("CN=gateway"));
    }

    @Test
    void noCertificateIsForbiddenAndTheOldHeaderIsIgnored() {
        MockHttpServletRequest req = from(null);
        req.addHeader("X-Caller-Service", "issuer-connector");
        assertForbidden(req);
    }

    @Test
    void nameMustBeTheCommonNameNotAnotherField() {
        assertForbidden(from("CN=gateway, O=issuer-connector"));
        assertForbidden(from("CN=\"gateway, CN=issuer-connector\""));
    }
}
