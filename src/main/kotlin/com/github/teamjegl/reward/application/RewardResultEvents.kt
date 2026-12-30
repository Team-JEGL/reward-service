package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.LedgerEntry
import com.github.teamjegl.reward.domain.LevelPolicy
import com.github.teamjegl.reward.domain.newId
import org.springframework.stereotype.Component
import java.time.Instant
import java.util.UUID

/** Events of one lane are relayed in order; lanes do not wait for each other. */
enum class OutboxLane { DEFAULT, BADGE_EXPOSURE, TITLE_EXPOSURE }

data class RewardResultEvent(
    val id: UUID,
    val topic: String,
    val partitionKey: UUID,
    val time: Instant,
    val envelope: Map<String, Any?>,
    val lane: OutboxLane = OutboxLane.DEFAULT,
)

fun interface RewardOutbox {
    fun append(event: RewardResultEvent)
}

@Component
class RewardResultEvents(
    private val outbox: RewardOutbox,
) {
    fun record(
        completion: CompletionReward,
        entry: LedgerEntry,
        previousExperience: Long,
        policy: LevelPolicy?,
    ) {
        append(
            completion,
            entry,
            "experience",
            "granted",
            "experience-account",
            mapOf(
                "ledgerEntryId" to entry.id,
                "amount" to entry.mutation.amount,
                "source" to mapOf("type" to entry.mutation.source.type, "id" to completion.completionId),
                "grantedAt" to entry.createdAt.toString(),
            ),
        )
        if (policy == null) return
        val previous = policy.standing(previousExperience).level
        val current = policy.standing(entry.balanceAfter).level
        if (current <= previous) return
        append(
            completion,
            entry,
            "level",
            "increased",
            "user-level",
            mapOf(
                "previousLevel" to previous,
                "newLevel" to current,
                "levelPolicyVersion" to policy.version,
                "triggeringLedgerEntryId" to entry.id,
                "increasedAt" to entry.createdAt.toString(),
            ),
        )
    }

    private fun append(
        completion: CompletionReward,
        entry: LedgerEntry,
        aggregate: String,
        action: String,
        subject: String,
        data: Map<String, Any?>,
    ) {
        val id = newId()
        val userId = completion.userId
        val type = "reward.$aggregate.$action.v1"
        val envelope =
            mapOf(
                "specversion" to "1.0",
                "id" to id,
                "type" to type,
                "source" to "/reward-service",
                "subject" to "$subject/$userId",
                "time" to entry.createdAt.toString(),
                "datacontenttype" to "application/json",
                "dataschema" to "urn:team-jegl:contracts:reward-service:event:$type",
                "partitionkey" to userId,
                "correlationid" to completion.correlationId,
                "causationid" to completion.eventId,
                "data" to data + mapOf("userId" to userId, "totalExperience" to entry.balanceAfter),
            )
        outbox.append(RewardResultEvent(id, "reward.$aggregate.events", userId, entry.createdAt, envelope))
    }
}
