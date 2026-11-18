package com.example.rabbitmqdemo.practice;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxTransactionPracticeService {

    private  final JdbcTemplate jdbcTemplate;

    public OutboxTransactionPracticeService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional
    public void commitScenario() {
        jdbcTemplate.update("""
                INSERT INTO orders(id, status)
                VALUES (1, 'CREATED')
                """);

        jdbcTemplate.update("""
                INSERT INTO outbox_events (id, aggregate_id, event_type)
                VALUES (100, 1, 'ORDER_CREATED')
                """);
    }


    @Transactional
    public void rollbackScenario() {
        jdbcTemplate.update("""
                INSERT INTO orders(id, status)
                VALUES (2, 'CREATED')
                """);

        jdbcTemplate.update("""
                INSERT INTO outbox_events (id, aggregate_id, event_type)
                VALUES (200, 2, 'ORDER_CREATED')
                """);

        throw new RuntimeException("teaching rollback");
    }

    @Transactional
    public void reset() {
        jdbcTemplate.update("DELETE FROM outbox_events");
        jdbcTemplate.update("DELETE FROM orders");
    }

    public DatabaseState state() {
        Integer orderCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders",
                Integer.class
        );

        Integer outboxCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events",
                Integer.class
        );

        return new DatabaseState(orderCount, outboxCount);
    }

    public record DatabaseState(
            Integer orders,
            Integer outboxEvents
    ) {

    }

}
