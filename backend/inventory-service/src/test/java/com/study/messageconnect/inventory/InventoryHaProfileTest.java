package com.study.messageconnect.inventory;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.core.env.StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME;
import static org.springframework.core.env.StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME;

class InventoryHaProfileTest {
    @Test
    void haProfileConfiguresThreeBrokersAndQuorumWrites() {
        new ApplicationContextRunner()
                .withPropertyValues("spring.profiles.active=ha", "spring.config.location=classpath:/")
                .withInitializer(context -> {
                    var sources = context.getEnvironment().getPropertySources();
                    sources.remove(SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
                    sources.remove(SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
                    new ConfigDataApplicationContextInitializer().initialize(context);
                })
                .run(context -> {
                    var environment = context.getEnvironment();
                    assertThat(environment.getProperty("spring.application.name")).isEqualTo("inventory-service");
                    assertThat(environment.getRequiredProperty("spring.kafka.bootstrap-servers", String[].class))
                            .containsExactly("localhost:19092", "localhost:29092", "localhost:39092");
                    assertThat(environment.getRequiredProperty("app.kafka.replication-factor", Integer.class))
                            .isEqualTo(3);
                    assertThat(environment.getRequiredProperty("app.kafka.min-insync-replicas", Integer.class))
                            .isEqualTo(2);
                });
    }
}
