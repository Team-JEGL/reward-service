package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.requireUuidV7
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Metrics
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

const val BADGE_AWARD_TOPIC = "badge.award.events"
private const val BADGE_AWARD_TYPE = "badge.award.granted.v1"
const val SKIPPED_BADGE_GRANTS = "reward.badge.grant.skipped"

interface BadgeAwardStore {
    /** Returns null when the award ID exists, the award limit is reached or the definition is deactivated. */
    fun insert(grant: BadgeGrant): BadgeAward?

    /** Whether the definition is launched. An unknown ID counts as launched, as a first grant registers it so. */
    fun launched(badgeId: UUID): Boolean

    fun find(awardId: UUID): BadgeAward?

    fun findByRevocationId(revocationId: UUID): BadgeAward?

    /** Moves an active award to its terminal state. Returns null when the award is missing or already revoked. */
    fun revoke(request: BadgeRevocationRequest): BadgeAward?

    /** Marks the definition deactivated so that no new award can be inserted. Returns false for an unknown badge. */
    fun deactivate(badgeId: UUID): Boolean

    /** Locks the next active awards of a badge in ID order. */
    fun lockActiveAwards(
        badgeId: UUID,
        limit: Int,
    ): List<UUID>
}

class BadgeGrantMismatch : RuntimeException("Badge grant changed for an existing award ID")

/**
 * Automatic badge grant entry point (challenge completion, level increase, future automatic engines).
 *
 * Rejects [BadgeSourceType.ADMIN_GRANT] with a runtime check so automatic paths cannot borrow the SYSTEM source and
 * bypass the `launch_flag` check (D-V41-110). When a definition is unlaunched, the grant is skipped without throwing
 * so the caller's transaction (XP, points, inbox) commits and is neither retried nor dead-lettered. Skipped grants are
 * not kept for a later retroactive award.
 */
@Service
class GrantBadge(
    private val store: BadgeAwardStore,
    private val outbox: RewardOutbox,
    private val exposures: DefinitionExposureEvents,
    private val meters: MeterRegistry = Metrics.globalRegistry,
) {
    @Autowired
    constructor(
        store: BadgeAwardStore,
        outbox: RewardOutbox,
        exposures: DefinitionExposureEvents,
        meters: ObjectProvider<MeterRegistry>,
    ) : this(store, outbox, exposures, meters.getIfAvailable { Metrics.globalRegistry })

    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * Awards a badge from an automatic source. The policy-owning caller supplies a stable award ID for retries and a
     * non-null UUIDv7 [causationId]. Reads `launch_flag` only; `condition_visibility` never blocks automatic grants.
     */
    @Transactional
    fun grant(
        request: BadgeGrant,
        causationId: UUID,
        correlationId: UUID? = null,
    ): BadgeAward? {
        require(request.sourceType != BadgeSourceType.ADMIN_GRANT) {
            "SYSTEM badge grants must use GrantSystemBadge"
        }
        requireUuidV7(causationId)
        correlationId?.let(::requireUuidV7)
        if (!store.launched(request.badgeId)) {
            skipUnlaunched(request)
            return null
        }
        return recordBadgeAward(store, outbox, exposures, request, causationId, correlationId)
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
}

/**
 * Dedicated entry point for SYSTEM badge grants ([BadgeSourceType.ADMIN_GRANT], D-V41-110).
 *
 * SYSTEM grants live in their own service so automatic grant paths are expected not to inject or call the
 * unlaunched-bypassing path. This is a convention, not enforced by types or dependency rules; [GrantBadge]'s
 * runtime rejection of `ADMIN_GRANT` is the actual guard on automatic paths. The caller supplies a stable award ID
 * for retries; unlaunched definitions are allowed regardless of `condition_visibility`.
 */
@Service
class GrantSystemBadge(
    private val store: BadgeAwardStore,
    private val outbox: RewardOutbox,
    private val exposures: DefinitionExposureEvents,
) {
    @Transactional
    fun grant(
        request: SystemBadgeGrant,
        causationId: UUID? = null,
        correlationId: UUID? = null,
    ): BadgeAward? {
        causationId?.let(::requireUuidV7)
        correlationId?.let(::requireUuidV7)
        return recordBadgeAward(store, outbox, exposures, request.toBadgeGrant(), causationId, correlationId)
    }
}

private fun recordBadgeAward(
    store: BadgeAwardStore,
    outbox: RewardOutbox,
    exposures: DefinitionExposureEvents,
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

    val exposure = exposures.grantField(DefinitionKind.BADGE, request.badgeId)
    publishBadgeAward(outbox, award, exposure, causationId, correlationId)
    return award
}

private fun publishBadgeAward(
    outbox: RewardOutbox,
    award: BadgeAward,
    exposure: Map<String, Any>?,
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
                buildMap {
                    put("awardId", request.awardId)
                    put("badgeId", request.badgeId)
                    put("userId", request.userId)
                    put("tier", request.tier)
                    put("badgeVisibility", request.visibility.name)
                    put("awardSequence", award.sequence)
                    put("source", mapOf("type" to request.sourceType.name, "id" to request.sourceId))
                    put("grantedAt", time)
                    exposure?.let { put("definitionExposure", it) }
                },
            )
        }
    outbox.append(RewardResultEvent(eventId, BADGE_AWARD_TOPIC, request.awardId, award.grantedAt, envelope))
}
