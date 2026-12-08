package com.study.messageconnect.observatory;

import com.study.messageconnect.common.topic.TopicNames;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.lang.reflect.Modifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservatoryServiceApplicationTest {
    @Test
    void exposesBootEntryPoint() throws NoSuchMethodException {
        assertTrue(ObservatoryServiceApplication.class.isAnnotationPresent(SpringBootApplication.class));

        var main = ObservatoryServiceApplication.class.getMethod("main", String[].class);
        assertTrue(Modifier.isStatic(main.getModifiers()));
        assertEquals(void.class, main.getReturnType());
    }

    @Test
    void sharesOrderTopicWithCommonEvents() {
        assertTrue(TopicNames.ALL_OBSERVED_TOPICS.contains(TopicNames.ORDER_EVENTS));
    }
}
