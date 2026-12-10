package com.github.teamjegl.reward.adapter.kafka

import com.github.teamjegl.reward.application.CompletionReward
import com.github.teamjegl.reward.domain.isUuid7
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.stereotype.Component
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.UUID

private const val COMPLETED = "challenge.participation.completed.v1"
private const val SOURCE = "/challenge-service"
private const val SCHEMA = "urn:team-jegl:contracts:challenge-service:event:$COMPLETED"
private const val MAX_REWARDS = 20

class InvalidCompletionEvent : RuntimeException("Invalid challenge completion event")

@Component
class CompletionEventReader(
    mapper: JsonMapper,
) {
    private val json =
        mapper.reader().with(
            DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
        )

    fun read(record: ConsumerRecord<String, String>): CompletionReward? {
        val envelope = parse(record.value())
        val type = envelope.text("type")
        if (type != COMPLETED) return null
        verifyEnvelope(envelope, record)
        val data = envelope.path("data")
        verifyData(data)
        val snapshot = rewardSnapshot(data.path("rewards"))
        val eventId = envelope.id("id")
        return CompletionReward(
            eventId,
            data.id("completionId"),
            data.id("userId"),
            snapshot.experience,
            snapshot.points,
            if (envelope.has("correlationid")) envelope.id("correlationid") else eventId,
            snapshot.badgeIds,
        )
    }

    private fun verifyEnvelope(
        envelope: JsonNode,
        record: ConsumerRecord<String, String>,
    ) {
        val contentType =
            record
                .headers()
                .lastHeader("content-type")
                ?.value()
                ?.decodeToString()
        val mediaType = contentType?.substringBefore(';')?.trim()
        checkEvent(mediaType.equals("application/cloudevents+json", ignoreCase = true))
        checkEvent(envelope.text("specversion") == "1.0")
        checkEvent(envelope.text("source") == SOURCE)
        checkEvent(envelope.text("datacontenttype") == "application/json")
        checkEvent(envelope.text("dataschema") == SCHEMA)
        envelope.utc("time")
        val participationId = envelope.path("data").id("participationId").toString()
        checkEvent(envelope.text("subject") == "participation/$participationId")
        checkEvent(envelope.text("partitionkey") == participationId && record.key() == participationId)
        listOf("causationid", "correlationid").filter(envelope::has).forEach { envelope.id(it) }
    }

    private fun verifyData(data: JsonNode) {
        checkEvent(data.isObject)
        data.id("challengeId")
        data.positiveLong("challengeVersion")
        data.positiveLong("completionSequence")
        data.text("progressMode")
        data.utc("completedAt")
    }

    private fun rewardSnapshot(rewards: JsonNode): RewardSnapshot {
        checkEvent(rewards.isArray && rewards.size() <= MAX_REWARDS)
        var experience = 0L
        var points = 0L
        val badgeIds = mutableSetOf<UUID>()
        for (reward in rewards) {
            when (reward.text("kind")) {
                "EXPERIENCE" -> {
                    experience = add(experience, reward.positiveLong("amount"))
                }

                "POINT" -> {
                    points = add(points, reward.positiveLong("amount"))
                }

                "BADGE" -> {
                    badgeIds += reward.id("badgeId")
                }
            }
        }
        return RewardSnapshot(experience, points, badgeIds)
    }

    private fun parse(value: String?): JsonNode =
        try {
            json.readTree(value ?: throw InvalidCompletionEvent()).also { checkEvent(it.isObject) }
        } catch (_: JacksonException) {
            throw InvalidCompletionEvent()
        }

    private fun JsonNode.positiveLong(field: String): Long {
        val node = path(field)
        checkEvent(node.isIntegralNumber && node.canConvertToLong() && node.asLong() > 0)
        return node.asLong()
    }

    private fun JsonNode.text(field: String): String {
        val node = path(field)
        checkEvent(node.isString)
        return node.asString().also { checkEvent(it.isNotBlank()) }
    }

    private fun JsonNode.id(field: String): UUID {
        val value = text(field)
        checkEvent(isUuid7(value))
        return UUID.fromString(value)
    }

    private fun JsonNode.utc(field: String) {
        val value = text(field)
        checkEvent(value.endsWith("Z"))
        try {
            Instant.parse(value)
        } catch (_: DateTimeParseException) {
            throw InvalidCompletionEvent()
        }
    }

    private fun add(
        total: Long,
        amount: Long,
    ): Long =
        try {
            Math.addExact(total, amount)
        } catch (_: ArithmeticException) {
            throw InvalidCompletionEvent()
        }

    private fun checkEvent(condition: Boolean) {
        if (!condition) throw InvalidCompletionEvent()
    }

    private data class RewardSnapshot(
        val experience: Long,
        val points: Long,
        val badgeIds: Set<UUID>,
    )
}
