package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.requireUuidV7
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

const val BADGE_AWARD_TOPIC = "badge.award.events"
private const val BADGE_AWARD_TYPE = "badge.award.granted.v1"

interface BadgeAwardStore {
    fun insert(grant: BadgeGrant): BadgeAward?

    fun insertChallengeAward(grant: BadgeGrant): BadgeAward?

    fun get(awardId: UUID): BadgeAward
}

class BadgeGrantMismatch : RuntimeException("Badge grant changed for an existing award ID")

@Service
class GrantBadge(
    private val store: BadgeAwardStore,
    private val outbox: RewardOutbox,
) {
    /** The policy-owning caller supplies a stable award ID for retries of one award. */
    @Transactional
    fun grant(
        request: BadgeGrant,
        causationId: UUID? = null,
        correlationId: UUID? = null,
    ): BadgeAward {
        require(request.sourceType == BadgeSourceType.ADMIN_GRANT || causationId != null)
        causationId?.let(::requireUuidV7)
        correlationId?.let(::requireUuidV7)
        val award = store.insert(request)
        if (award == null) {
            val existing = store.get(request.awardId)
            if (existing.grant != request) throw BadgeGrantMismatch()
            return existing
        }

        publish(award, causationId, correlationId)
        return award
    }

    @Transactional
    fun grantChallengeCompletion(
        event: CompletionReward,
        badgeId: UUID,
    ) {
        val request =
            BadgeGrant(
                newId(),
                badgeId,
                event.userId,
                tier = null,
                visibility = BadgeVisibility.PUBLIC,
                sourceType = BadgeSourceType.CHALLENGE_COMPLETION,
                sourceId = event.completionId,
            )
        requireUuidV7(event.eventId)
        requireUuidV7(event.correlationId)
        store.insertChallengeAward(request)?.let { publish(it, event.eventId, event.correlationId) }
    }

    private fun publish(
        award: BadgeAward,
        causationId: UUID?,
        correlationId: UUID?,
    ) {
        val request = award.grant
        val eventId = newId()
        val time = award.grantedAt.toString()
        val envelope =
            buildMap {
                put("specversion", "1.0")
                put("id", eventId)
                put("type", BADGE_AWARD_TYPE)
                put("source", "/badge-service")
                put("subject", "award/${request.awardId}")
                put("time", time)
                put("datacontenttype", "application/json")
                put("dataschema", "urn:team-jegl:contracts:badge-service:event:$BADGE_AWARD_TYPE")
                put("partitionkey", request.awardId)
                causationId?.let { put("causationid", it) }
                correlationId?.let { put("correlationid", it) }
                put(
                    "data",
                    mapOf(
                        "awardId" to request.awardId,
                        "badgeId" to request.badgeId,
                        "userId" to request.userId,
                        "tier" to request.tier,
                        "badgeVisibility" to request.visibility.name,
                        "awardSequence" to award.sequence,
                        "source" to mapOf("type" to request.sourceType.name, "id" to request.sourceId),
                        "grantedAt" to time,
                    ),
                )
            }
        outbox.append(RewardResultEvent(eventId, BADGE_AWARD_TOPIC, request.awardId, award.grantedAt, envelope))
    }
}
