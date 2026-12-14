package com.github.teamjegl.reward.adapter.kafka

import com.github.teamjegl.reward.application.TITLE_AWARD_TOPIC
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
    fun publish() {
        // Do not overtake a pending event for the same Kafka partition key.
        // Title awards stay durable while the common envelope and topic registrations are pending.
        val pending =
            db
                .sql(
                    """
                    SELECT id, topic, partition_key, payload FROM outbox_event
                    WHERE published_at IS NULL AND topic <> :draftTitleTopic
                    ORDER BY sequence_number LIMIT 1 FOR UPDATE
                    """.trimIndent(),
                ).param("draftTitleTopic", TITLE_AWARD_TOPIC)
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
