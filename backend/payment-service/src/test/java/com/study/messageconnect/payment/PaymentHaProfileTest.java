package com.study.messageconnect.payment;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.StandardEnvironment;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentHaProfileTest {
    @Test
    void bindsHaBrokerAndReplicationSettingsWithDurableProducerDefaults() {
        new ApplicationContextRunner()
                .withInitializer(context -> {
                    var environment = context.getEnvironment();
                    // Verify the packaged profile independently of developer and CI broker overrides.
                    environment.getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
                    environment.getPropertySources().remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
                    environment.setActiveProfiles("ha");
                    new ConfigDataApplicationContextInitializer().initialize(context);
                })
                .withUserConfiguration(KafkaPropertiesConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    var kafka = context.getBean(KafkaProperties.class);
                    assertThat(kafka.getBootstrapServers())
                            .containsExactly("localhost:19092", "localhost:29092", "localhost:39092");
                    assertThat(context.getEnvironment().getRequiredProperty("app.kafka.replication-factor", Integer.class))
                            .isEqualTo(3);
                    assertThat(context.getEnvironment().getRequiredProperty("app.kafka.min-insync-replicas", Integer.class))
                            .isEqualTo(2);
                    assertThat(kafka.getProducer().getAcks()).isEqualTo("all");
                    assertThat(kafka.getProducer().getProperties())
                            .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(KafkaProperties.class)
    static class KafkaPropertiesConfiguration {
    }
}
