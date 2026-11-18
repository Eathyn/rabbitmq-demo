package com.example.rabbitmqdemo.practice;

import com.example.rabbitmqdemo.mq.DemoMessage;
import com.example.rabbitmqdemo.mq.RabbitConfig;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
public class OutboxDispatcherPracticeService {

    private final JdbcTemplate jdbcTemplate;
    private final RabbitTemplate rabbitTemplate;

    public OutboxDispatcherPracticeService(
            JdbcTemplate jdbcTemplate,
            RabbitTemplate rabbitTemplate
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.rabbitTemplate = rabbitTemplate;
    }

    public DispatchResult dispatchResult() {

        // 获取 outbox_events 表中的数据
        List<OutboxRow> pending = jdbcTemplate.query("""
                SELECT id, aggregate_id, event_type, published_at
                FROM outbox_events
                WHERE published_at IS NULL
                ORDER BY id
                """,
                (rs, rowNum) -> new OutboxRow(
                        rs.getLong("id"),
                        rs.getLong("aggregate_id"),
                        rs.getString("event_type"),
                        rs.getObject("published_at", LocalDateTime.class)
                )
        );

        int markedPublished = 0;

        for (OutboxRow event : pending) {

            CorrelationData correlation = new CorrelationData("outbox-" + event.id());

            // producer 向 RabbitMQ broker 发送消息
            rabbitTemplate.convertAndSend(
                    RabbitConfig.EXCHANGE,
                    RabbitConfig.ROUTING_KEY,
                    new DemoMessage(event.aggregatedId()),
                    correlation
            );

            try {
                CorrelationData.Confirm confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);
                ReturnedMessage returned = correlation.getReturned();
                System.out.println("outbox id = " + event.id());
                System.out.println("confirm ack = " + confirm.isAck());
                System.out.println("returned message = " + (returned == null ? "null" : "not null"));

                // 如果 publish confirm ACK = true 且 消息被成功路由到 queue 中，则更新 published_at 字段，代表这条消息已经成功从 producer 发送到 broker
                if (confirm.isAck() && returned == null) {
                    int affectedRows = jdbcTemplate.update("""
                                    UPDATE outbox_events
                                    SET published_at = CURRENT_TIMESTAMP
                                    WHERE id = ?
                                        AND published_at IS NULL
                                    """,
                            event.id()
                    );
                    markedPublished += affectedRows;
                    System.out.println("markPublished affectedRows = " + affectedRows);
                } else {
                    System.out.println("not marked published");
                }
            } catch (Exception e) {
                System.out.println("publish result failed or unknown; keep unpublished");
                e.printStackTrace();
            }
        }

        return new DispatchResult(
                pending.size(),
                markedPublished
        );
    }

    public OutboxStatus status(long id) {
        return jdbcTemplate.queryForObject("""
                SELECT id, aggregate_id, event_type, published_at
                FROM outbox_events
                WHERE id = ?
                """,
                (rs, rowNum) -> new OutboxStatus(
                        rs.getLong("id"),
                        rs.getLong("aggregate_id"),
                        rs.getString("event_type"),
                        rs.getObject("published_at", LocalDateTime.class)
                ),
                id
        );
    }

    private record OutboxRow(
            long id,
            long aggregatedId,
            String eventType,
            LocalDateTime publishedAt
    ) {
    }

    public record DispatchResult(
            int attempted,
            int markedPublished
    ) {
    }

    public record OutboxStatus(
            long id,
            long aggregateId,
            String eventType,
            LocalDateTime publishedAt
    ) {
    }
}
