package com.study.messageconnect.order;

import com.study.messageconnect.common.event.KeyStrategy;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;

public final class OrderRequests {
    private OrderRequests() {}

    public record Create(
            @NotBlank @Size(max = 255) String customerId,
            @NotBlank @Size(max = 255) String productCode,
            @Positive int quantity,
            @NotNull @PositiveOrZero BigDecimal amount,
            @NotNull KeyStrategy keyStrategy) {}

    public record Burst(
            @Min(1) @Max(200) int count,
            @NotBlank @Size(max = 255) String productCode,
            @NotNull KeyStrategy keyStrategy,
            @Min(0) @Max(500) int intervalMs) {}

    public record CreateAndCancel(
            @NotBlank @Size(max = 255) String productCode,
            @Positive int quantity,
            @NotNull KeyStrategy keyStrategy) {}

    public record Chaos(
            @NotNull Boolean outboxEnabled,
            @NotNull Boolean simulateDualWriteFailure,
            @Positive int duplicatePublishCount) {}
}
