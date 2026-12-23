package dev.cardswitch.vault;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import javax.naming.InvalidNameException;
import javax.naming.ldap.LdapName;
import java.security.cert.X509Certificate;
import java.util.Set;

@RestController
@RequestMapping("/v1/tokens")
public class TokenController {

    public record TokenizeRequest(String pan) {}
    public record DetokenizeResponse(String pan) {}

    private final TokenService service;
    private final Set<String> tokenizeCallers;
    private final Set<String> detokenizeCallers;

    public TokenController(TokenService service,
                           @Value("${vault.tokenize-callers}") Set<String> tokenizeCallers,
                           @Value("${vault.detokenize-callers}") Set<String> detokenizeCallers) {
        this.service = service;
        this.tokenizeCallers = tokenizeCallers;
        this.detokenizeCallers = detokenizeCallers;
    }

    @PostMapping
    public TokenService.TokenInfo tokenize(@RequestBody TokenizeRequest req, HttpServletRequest http) {
        requireCaller(http, tokenizeCallers);
        try {
            return service.tokenize(req.pan());
        } catch (TokenService.InvalidCardException e) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, e.getMessage());
        }
    }

    @GetMapping("/{token}")
    public TokenService.TokenInfo lookup(@PathVariable String token, HttpServletRequest http) {
        requireCaller(http, tokenizeCallers);
        return service.lookup(token).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    /** Returns the PAN. The gateway may create tokens but not reverse them. */
    @PostMapping("/{token}/detokenize")
    public DetokenizeResponse detokenize(@PathVariable String token, HttpServletRequest http) {
        requireCaller(http, detokenizeCallers);
        return service.detokenize(token)
                .map(DetokenizeResponse::new)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    /** The TLS layer has already checked the certificate against our CA. */
    private static void requireCaller(HttpServletRequest http, Set<String> allowed) {
        String caller = commonName((X509Certificate[]) http.getAttribute("jakarta.servlet.request.X509Certificate"));
        if (caller == null || !allowed.contains(caller)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "caller not allowed");
        }
    }

    static String commonName(X509Certificate[] chain) {
        if (chain == null || chain.length == 0) {
            return null;
        }
        try {
            return new LdapName(chain[0].getSubjectX500Principal().getName()).getRdns().stream()
                    .filter(rdn -> rdn.getType().equalsIgnoreCase("CN"))
                    .map(rdn -> rdn.getValue().toString())
                    .findFirst().orElse(null);
        } catch (InvalidNameException e) {
            return null;
        }
    }
}
