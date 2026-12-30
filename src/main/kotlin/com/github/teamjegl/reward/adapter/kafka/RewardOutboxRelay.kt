package com.github.teamjegl.reward.adapter.kafka

import com.github.teamjegl.reward.application.OutboxLane
import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.util.UUID
import java.util.concurrent.TimeUnit

@Component
@ConditionalOnProperty("reward.kafka.enabled", havingValue = "true", matchIfMissing = true)
class RewardOutboxRelay(
    private val db: JdbcClient,
    private val kafka: KafkaTemplate<String, String>,
) {
    @Scheduled(fixedDelay = 250)
    @Transactional(rollbackFor = [Exception::class])
    fun publish() = publishNext(OutboxLane.DEFAULT)

    @Transactional(rollbackFor = [Exception::class])
    fun publish(lane: OutboxLane) = publishNext(lane)

    private fun publishNext(lane: OutboxLane) {
        // Do not overtake a pending event for the same Kafka partition key.
        val pending =
            db
                .sql(
                    """
                    SELECT id, topic, partition_key, payload FROM outbox_event
                    WHERE published_at IS NULL AND lane = :lane
                    ORDER BY sequence_number LIMIT 1 FOR UPDATE
                    """.trimIndent(),
                ).param("lane", lane.name)
                .query { row, _ ->
                    val record =
                        ProducerRecord(row.getString("topic"), row.getString("partition_key"), row.getString("payload"))
                    row.getObject("id", UUID::class.java) to record
                }.optional()
                .orElse(null) ?: return
        val (id, record) = pending
        record.headers().add("content-type", "application/cloudevents+json".toByteArray())
        kafka.send(record).get(10, TimeUnit.SECONDS)
        db.sql("UPDATE outbox_event SET published_at = clock_timestamp() WHERE id = ?").param(id).update()
    }
}
