package com.study.messageconnect.order;

import org.flywaydb.core.api.Location;
import org.flywaydb.core.api.ResourceProvider;
import org.flywaydb.core.api.resource.LoadableResource;
import org.flywaydb.core.internal.resource.classpath.ClassPathResource;
import org.springframework.boot.autoconfigure.flyway.FlywayConfigurationCustomizer;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

@TestConfiguration(proxyBeanMethods = false)
class OrderH2FlywayConfiguration {
    private static final String MIGRATION_PATH = "db/migration/";
    private static final String V2 = "V2__add_order_saga_tables.sql";

    @Bean
    FlywayConfigurationCustomizer h2MigrationSyntax() {
        var location = new Location("classpath:" + MIGRATION_PATH);
        var loader = getClass().getClassLoader();
        List<LoadableResource> migrations = List.of(
                new ClassPathResource(location, MIGRATION_PATH + "V1__init_order_schema.sql", loader, UTF_8),
                new ClassPathResource(location, MIGRATION_PATH + V2, loader, UTF_8) {
                    @Override
                    public Reader read() {
                        try (var reader = new BufferedReader(super.read())) {
                            // H2 requires separate ALTER TABLE statements for these two additions.
                            String sql = String.join("\n", reader.lines().toList());
                            return new StringReader(sql.replaceFirst(",\\s+ADD COLUMN inventory_outcome",
                                    ";\nALTER TABLE order_svc.orders ADD COLUMN inventory_outcome"));
                        } catch (IOException ex) {
                            throw new UncheckedIOException(ex);
                        }
                    }
                });

        return configuration -> configuration.resourceProvider(new ResourceProvider() {
            @Override
            public LoadableResource getResource(String name) {
                return migrations.stream()
                        .filter(resource -> name.equals(resource.getAbsolutePath())
                                || name.equals(resource.getRelativePath()) || name.equals(resource.getFilename()))
                        .findFirst().orElse(null);
            }

            @Override
            public Collection<LoadableResource> getResources(String prefix, String[] suffixes) {
                return migrations.stream()
                        .filter(resource -> resource.getFilename().startsWith(prefix))
                        .filter(resource -> Arrays.stream(suffixes).anyMatch(resource.getFilename()::endsWith))
                        .toList();
            }
        });
    }
}
