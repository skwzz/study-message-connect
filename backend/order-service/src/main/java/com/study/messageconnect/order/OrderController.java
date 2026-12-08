package com.study.messageconnect.order;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final OrderCommandService commands;

    public OrderController(OrderCommandService commands) {
        this.commands = commands;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public OrderCommandService.OrderResult create(@Valid @RequestBody OrderRequests.Create request) {
        return commands.create(request);
    }

    @PostMapping("/{orderId}/cancel")
    public OrderCommandService.OrderResult cancel(@PathVariable UUID orderId) {
        return commands.cancel(orderId);
    }

    @PostMapping("/burst")
    @ResponseStatus(HttpStatus.CREATED)
    public List<OrderCommandService.OrderResult> burst(@Valid @RequestBody OrderRequests.Burst request) {
        return commands.burst(request);
    }

    @PostMapping("/create-and-cancel")
    @ResponseStatus(HttpStatus.CREATED)
    public OrderCommandService.OrderResult createAndCancel(@Valid @RequestBody OrderRequests.CreateAndCancel request) {
        return commands.createAndCancel(request);
    }
}
