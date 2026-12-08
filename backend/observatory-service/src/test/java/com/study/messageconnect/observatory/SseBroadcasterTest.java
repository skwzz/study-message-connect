package com.study.messageconnect.observatory;

import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class SseBroadcasterTest {
    @Test
    void streamsNamedEventsWithJsonPayloads() throws Exception {
        var broadcaster = new SseBroadcaster();
        var mvc = MockMvcBuilders.standaloneSetup(broadcaster).build();
        var result = mvc.perform(get("/api/stream/events"))
                .andExpect(request().asyncStarted())
                .andReturn();

        for (var event : SseBroadcaster.Event.values()) {
            broadcaster.broadcast(event, Map.of("id", 42));
            assertThat(result.getResponse().getContentAsString()).contains("event:" + event.name() + "\n");
        }
        assertThat(MediaType.parseMediaType(result.getResponse().getContentType()))
                .matches(MediaType.TEXT_EVENT_STREAM::isCompatibleWith);
        assertThat(result.getResponse().getContentAsString()).contains("data:{\"id\":42}\n\n");
    }

    @Test
    void removesFailedEmitterAndContinuesToDeliver() throws Exception {
        var broadcaster = new SseBroadcaster();
        var broken = broadcaster.register(mock(SseEmitter.class));
        var healthy = broadcaster.register(mock(SseEmitter.class));
        var error = new IOException("closed");
        doThrow(error).when(broken).send(any(SseEmitter.SseEventBuilder.class));

        broadcaster.broadcast(SseBroadcaster.Event.MESSAGE_OBSERVED, Map.of());
        broadcaster.broadcast(SseBroadcaster.Event.LAG_SNAPSHOT, Map.of());

        verify(broken).send(any(SseEmitter.SseEventBuilder.class));
        verify(broken).completeWithError(error);
        verify(healthy, times(2)).send(any(SseEmitter.SseEventBuilder.class));
    }
}
