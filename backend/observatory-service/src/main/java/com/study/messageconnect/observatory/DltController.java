package com.study.messageconnect.observatory;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import static com.study.messageconnect.observatory.DltRecordEntity.DltRecord;

@RestController
@RequestMapping("/api/dlt/records")
public class DltController {
    private final DltReplayService replay;

    public DltController(DltReplayService replay) {
        this.replay = replay;
    }

    @GetMapping
    public List<DltRecord> records(@RequestParam(defaultValue = "ALL") String status) {
        return replay.list(status);
    }

    @GetMapping("/{id}")
    public DltRecord record(@PathVariable long id) {
        return replay.get(id);
    }

    @PostMapping("/{id}/replay")
    public DltRecord replay(@PathVariable long id, @RequestBody(required = false) ReplayRequest request) {
        return request == null ? replay.replay(id, null, null)
                : replay.replay(id, request.editedPayload(), request.overrideKey());
    }

    @PostMapping("/replay-batch")
    public List<DltRecord> replayBatch(@RequestBody BatchRequest request) {
        return replay.replayBatch(request.ids());
    }

    public record ReplayRequest(String editedPayload, String overrideKey) {}
    public record BatchRequest(List<Long> ids) {}
}
