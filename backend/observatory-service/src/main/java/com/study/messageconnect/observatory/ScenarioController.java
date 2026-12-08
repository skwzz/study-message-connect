package com.study.messageconnect.observatory;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/scenarios")
public class ScenarioController {
    private final ScenarioOrchestrator scenarios;

    public ScenarioController(ScenarioOrchestrator scenarios) {
        this.scenarios = scenarios;
    }

    @GetMapping
    public List<ScenarioOrchestrator.Metadata> list() {
        return scenarios.list();
    }

    @PostMapping("/{scenarioId}/apply")
    public ScenarioOrchestrator.Result apply(@PathVariable String scenarioId, @RequestBody ApplyRequest request) {
        return scenarios.apply(scenarioId, request.phase(), request.autoTrigger());
    }

    public record ApplyRequest(String phase, boolean autoTrigger) {}
}
