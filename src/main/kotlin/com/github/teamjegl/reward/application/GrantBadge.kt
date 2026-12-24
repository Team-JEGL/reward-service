package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.requireUuidV7
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Metrics
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

const val BADGE_AWARD_TOPIC = "badge.award.events"
private const val BADGE_AWARD_TYPE = "badge.award.granted.v1"
const val SKIPPED_BADGE_GRANTS = "reward.badge.grant.skipped"

interface BadgeAwardStore {
    fun insert(grant: BadgeGrant): BadgeAward?

    /** Whether the definition is launched. An unknown ID counts as launched, as a first grant registers it so. */
    fun launched(badgeId: UUID): Boolean

    fun find(awardId: UUID): BadgeAward?
}

class BadgeGrantMismatch : RuntimeException("Badge grant changed for an existing award ID")

@Service
class GrantBadge(
    private val store: BadgeAwardStore,
    private val outbox: RewardOutbox,
    private val meters: MeterRegistry = Metrics.globalRegistry,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * The policy-owning caller supplies a stable award ID for retries of one award.
     *
     * Only a SYSTEM grant ([BadgeSourceType.ADMIN_GRANT]) may award an unlaunched badge (D-V41-110). Every automatic
     * source skips it and returns null without throwing, so the caller's transaction (XP, points, inbox) still
     * commits and is neither retried nor dead-lettered. The check reads `launch_flag` only; a hidden condition never
     * affects whether a badge can be granted. Skipped grants are not kept for a later retroactive award.
     */
    @Transactional
    fun grant(
        request: BadgeGrant,
        causationId: UUID? = null,
        correlationId: UUID? = null,
    ): BadgeAward? {
        require(request.sourceType == BadgeSourceType.ADMIN_GRANT || causationId != null)
        causationId?.let(::requireUuidV7)
        correlationId?.let(::requireUuidV7)
        if (request.sourceType != BadgeSourceType.ADMIN_GRANT && !store.launched(request.badgeId)) {
            skipUnlaunched(request)
            return null
        }
        return record(request, causationId, correlationId)
    }

    private fun record(
        request: BadgeGrant,
        causationId: UUID?,
        correlationId: UUID?,
    ): BadgeAward? {
        val award = store.insert(request)
        if (award == null) {
            val existing = store.find(request.awardId)
            if (existing != null && existing.grant != request) throw BadgeGrantMismatch()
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
        grant(request, event.eventId, event.correlationId)
    }

    /** Records the skip by badge ID and source only; the definition code is never logged. */
    private fun skipUnlaunched(request: BadgeGrant) {
        logger.info(
            "Skipped unlaunched badge grant badgeId={} source={} sourceId={}",
            request.badgeId,
            request.sourceType,
            request.sourceId,
        )
        meters
            .counter(
                SKIPPED_BADGE_GRANTS,
                "reason",
                "UNLAUNCHED",
                "source",
                request.sourceType.name,
                "badgeId",
                request.badgeId.toString(),
            ).increment()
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
