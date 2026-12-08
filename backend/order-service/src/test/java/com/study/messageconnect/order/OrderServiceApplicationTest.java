package com.study.messageconnect.order;

import com.study.messageconnect.common.topic.TopicNames;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.lang.reflect.Modifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderServiceApplicationTest {
    @Test
    void exposesBootEntryPoint() throws NoSuchMethodException {
        assertTrue(OrderServiceApplication.class.isAnnotationPresent(SpringBootApplication.class));

        var main = OrderServiceApplication.class.getMethod("main", String[].class);
        assertTrue(Modifier.isStatic(main.getModifiers()));
        assertEquals(void.class, main.getReturnType());
    }

    @Test
    void sharesOrderTopicWithCommonEvents() {
        assertTrue(TopicNames.ALL_OBSERVED_TOPICS.contains(TopicNames.ORDER_EVENTS));
    }
}
