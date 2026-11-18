package com.example.rabbitmqdemo.practice;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/practice/outbox-transaction")
public class OutboxTransactionPracticeController {

    private final OutboxTransactionPracticeService service;

    public OutboxTransactionPracticeController(OutboxTransactionPracticeService service) {
        this.service = service;
    }

    @PostMapping("/reset")
    public OutboxTransactionPracticeService.DatabaseState reset() {
        service.reset();
        return service.state();
    }

    @PostMapping("/commit")
    public OutboxTransactionPracticeService.DatabaseState commit() {
        service.commitScenario();
        return service.state();
    }

    @PostMapping("/rollback")
    public void rollback() {
        service.rollbackScenario();
    }

    @GetMapping("/state")
    public OutboxTransactionPracticeService.DatabaseState state() {
        return service.state();
    }

}
