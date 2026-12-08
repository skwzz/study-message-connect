package com.study.messageconnect.payment;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class PaymentInternalControllerTest {
    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    private final PaymentInternalController controller = new PaymentInternalController(mock(), mock(),
            new PaymentChaosState(), mock(), registry, mock());

    @Test
    void pausesAndResumesAllPaymentListeners() {
        var order = register(OrderEventsPaymentListener.LISTENER_ID);
        var retry1 = register(OrderEventsPaymentListener.RETRY_1_LISTENER_ID);
        var retry2 = register(OrderEventsPaymentListener.RETRY_2_LISTENER_ID);

        controller.pause();
        controller.resume();

        for (var container : List.of(order, retry1, retry2)) {
            verify(container).pause();
            verify(container).resume();
        }
    }

    @Test
    void leavesAvailableListenersAloneWhenRetryListenerIsMissing() {
        var order = register(OrderEventsPaymentListener.LISTENER_ID);
        var retry1 = register(OrderEventsPaymentListener.RETRY_1_LISTENER_ID);

        assertThatThrownBy(controller::pause).isInstanceOf(ResponseStatusException.class)
                .hasMessageContaining("503");

        verifyNoInteractions(order, retry1);
    }

    private MessageListenerContainer register(String id) {
        var container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainer(id)).thenReturn(container);
        return container;
    }
}
