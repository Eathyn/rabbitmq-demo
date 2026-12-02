package com.example.rabbitmqdemo.practice;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/practice/outbox-dispatch")
public class OutboxDispatcherPracticeController {

    private final OutboxDispatcherPracticeService service;

    public OutboxDispatcherPracticeController(OutboxDispatcherPracticeService service) {
        this.service = service;
    }

    @PostMapping("/dispatch")
    public OutboxDispatcherPracticeService.DispatchResult dispatch() {
        return service.dispatchResult();
    }

    @GetMapping("/status/{id}")
    public OutboxDispatcherPracticeService.OutboxStatus status(
            @PathVariable long id
    ) {
        return service.status(id);
    }

    @PostMapping("/simulate-unknown-once")
    public OutboxDispatcherPracticeService.DispatchResult
    simulateUnknownOnce() {
        return service.dispatchWithSimulatedUnknownOnce();
    }

}
