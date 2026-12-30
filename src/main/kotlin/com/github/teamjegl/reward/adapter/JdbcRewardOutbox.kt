package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.RewardOutbox
import com.github.teamjegl.reward.application.RewardResultEvent
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import tools.jackson.databind.json.JsonMapper
import java.time.ZoneOffset

@Repository
class JdbcRewardOutbox(
    private val db: JdbcClient,
    private val mapper: JsonMapper,
) : RewardOutbox {
    override fun append(event: RewardResultEvent) {
        db
            .sql(
                """
                INSERT INTO outbox_event (id, topic, partition_key, payload, created_at, lane)
                VALUES (:id, :topic, :key, :payload, :createdAt, :lane)
                """.trimIndent(),
            ).param("id", event.id)
            .param("topic", event.topic)
            .param("key", event.partitionKey.toString())
            .param("payload", mapper.writeValueAsString(event.envelope))
            .param("createdAt", event.time.atOffset(ZoneOffset.UTC))
            .param("lane", event.lane.name)
            .update()
    }
}
