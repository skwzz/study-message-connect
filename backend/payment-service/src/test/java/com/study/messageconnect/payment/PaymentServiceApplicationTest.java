package com.study.messageconnect.payment;

import com.study.messageconnect.common.topic.TopicNames;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.lang.reflect.Modifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaymentServiceApplicationTest {
    @Test
    void exposesBootEntryPoint() throws NoSuchMethodException {
        assertTrue(PaymentServiceApplication.class.isAnnotationPresent(SpringBootApplication.class));

        var main = PaymentServiceApplication.class.getMethod("main", String[].class);
        assertTrue(Modifier.isStatic(main.getModifiers()));
        assertEquals(void.class, main.getReturnType());
    }

    @Test
    void sharesOrderTopicWithCommonEvents() {
        assertTrue(TopicNames.ALL_OBSERVED_TOPICS.contains(TopicNames.ORDER_EVENTS));
    }
}
