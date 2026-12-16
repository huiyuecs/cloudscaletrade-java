package com.cloudscaletrade;

import java.util.*;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/admin/consumer-drill")
@ConditionalOnProperty(name="app.consumer-drill-enabled",havingValue="true")
public class ConsumerDrillController {
    private final ConsumerDrill drill;
    private final AccountAccess access;
    private final ConsistencyVerifier verifier;
    public ConsumerDrillController(ConsumerDrill drill,AccountAccess access,ConsistencyVerifier verifier) {
        this.drill=drill; this.access=access; this.verifier=verifier;
    }
    public record Control(@NotNull @Pattern(regexp="PAUSE|RESUME") String action,
                          @NotBlank @Size(min=5,max=500) String reason) {}
    @GetMapping public Map<String,Object> status() { return drill.status(); }
    @PostMapping public Map<String,Object> control(@Valid @RequestBody Control body) {
        return drill.change(access.userId(),body.action(),body.reason());
    }
    @GetMapping("/accounts/{account}/verify") public Map<String,Object> verify(@PathVariable UUID account) {
        return verifier.verify(account);
    }
}
