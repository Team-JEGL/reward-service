package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeRevocationReason
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.requireUuidV7
import org.springframework.beans.factory.annotation.Value
import org.springframework.dao.DuplicateKeyException
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID

internal const val BADGE_AWARD_REVOKED_TYPE = "badge.award.revoked.v1"
const val BADGE_AWARD_REVOKED_ACTION = "BADGE_AWARD_REVOKED"
private const val BADGE_AWARD_TARGET = "badge-award"
const val BADGE_REVOCATION_FLAG = "reward.badge.revocation.enabled"

class BadgeAwardNotFound : RuntimeException("Badge award does not exist")

class BadgeNotFound : RuntimeException("Badge definition does not exist")

class BadgeRevocationMismatch : RuntimeException("Badge revocation changed for an existing revocation ID")

class BadgeRevocationDisabled : RuntimeException("Badge revocation is disabled")

/**
 * Gate for badge revocation, definition deactivation and their `badge.award.revoked.v1` publication. Default OFF:
 * only an explicit `true` turns it on, and a missing or malformed value stays OFF (V41-C2). Turn it on only after the
 * user-service revocation consumer (DL-U03) is deployed and its own flag (`USER_BADGE_REVOCATION_CONSUMER_ENABLED`,
 * default OFF) is on; until then user-service commits the revocation without applying it and the event is lost.
 */
@Component
class BadgeRevocationFlag(
    @Value("\${$BADGE_REVOCATION_FLAG:false}") raw: String,
) {
    val enabled: Boolean = raw.trim() == "true"
}

@Service
class RevokeBadge(
    private val store: BadgeAwardStore,
    private val outbox: RewardOutbox,
    private val audit: AdminAuditStore,
    private val flag: BadgeRevocationFlag,
    transactionManager: PlatformTransactionManager,
) {
    private val transactions = TransactionTemplate(transactionManager)

    /**
     * Revokes one award. The award update, its `badge.award.revoked.v1` Outbox record and the audit record commit
     * together. Revoking an already revoked award returns the stored result without a new event or audit record.
     * The flag is checked before the transaction starts, so while it is OFF no connection is taken and nothing is read
     * or written.
     */
    fun revoke(
        request: BadgeRevocationRequest,
        actor: RevocationActor,
    ): BadgeAward {
        if (!flag.enabled) throw BadgeRevocationDisabled()
        return checkNotNull(transactions.execute { revokeInTransaction(request, actor) })
    }

    private fun revokeInTransaction(
        request: BadgeRevocationRequest,
        actor: RevocationActor,
    ): BadgeAward {
        store.findByRevocationId(request.revocationId)?.let { replayed ->
            return replay(replayed, request)
        }
        val revoked =
            try {
                store.revoke(request)
            } catch (_: DuplicateKeyException) {
                // A concurrent request committed the same revocation ID for another award.
                throw BadgeRevocationMismatch()
            }
        return revoked?.also { record(it, request, actor) } ?: alreadyRevoked(request)
    }

    private fun record(
        award: BadgeAward,
        request: BadgeRevocationRequest,
        actor: RevocationActor,
    ) {
        val revocation = checkNotNull(award.revocation)
        outbox.append(badgeRevokedEvent(award))
        audit.append(
            awardRevocationAudit(
                revocation.eventId,
                BADGE_AWARD_REVOKED_ACTION,
                BADGE_AWARD_TARGET,
                award.grant.awardId,
                revocation.reason.name,
                request.evidenceId,
                actor,
                revocation.causationId,
                revocation.revokedAt,
            ),
        )
    }

    /** The award is missing or already revoked, possibly by a concurrent request with the same revocation ID. */
    private fun alreadyRevoked(request: BadgeRevocationRequest): BadgeAward {
        val existing = store.find(request.awardId) ?: throw BadgeAwardNotFound()
        val sameRequest = checkNotNull(existing.revocation).revocationId == request.revocationId
        return if (sameRequest) replay(existing, request) else existing
    }

    private fun replay(
        existing: BadgeAward,
        request: BadgeRevocationRequest,
    ): BadgeAward {
        val revocation = checkNotNull(existing.revocation)
        val evidence = audit.find(BADGE_AWARD_REVOKED_ACTION, BADGE_AWARD_TARGET, existing.grant.awardId.toString())
        val same =
            existing.grant.awardId == request.awardId && revocation.reason == request.reason &&
                revocation.causationId == request.causationId && evidence?.evidenceId == request.evidenceId
        if (!same) throw BadgeRevocationMismatch()
        return existing
    }
}

@Service
class DeactivateBadge(
    private val store: BadgeAwardStore,
    private val revokeBadge: RevokeBadge,
    private val exposures: DefinitionExposureEvents,
    private val flag: BadgeRevocationFlag,
    transactionManager: PlatformTransactionManager,
    @param:Value("\${reward.badge.deactivation-batch-size:500}") private val batchSize: Int,
) {
    private val transactions = TransactionTemplate(transactionManager)

    init {
        require(batchSize > 0)
    }

    /**
     * Deactivates the badge, then revokes every active award with one `DEFINITION_DEACTIVATED` event each.
     * [causationId] is the ID of the event or command that triggered the deactivation. Each batch commits on its
     * own, so a retry with the same arguments resumes with the awards that are still active. Every revocation is
     * audited with [evidenceId] and [actor]. While the revocation flag is OFF the definition stays unchanged.
     */
    fun deactivate(
        badgeId: UUID,
        causationId: UUID,
        evidenceId: UUID,
        actor: RevocationActor,
    ): Int {
        if (!flag.enabled) throw BadgeRevocationDisabled()
        listOf(causationId, evidenceId).forEach(::requireUuidV7)
        // After this commit no grant can insert an award for the badge, so the batches below drain a closed set.
        transactions.executeWithoutResult {
            exposures.recording(DefinitionKind.BADGE, badgeId) {
                if (!store.deactivate(badgeId)) throw BadgeNotFound()
            }
        }
        var total = 0
        do {
            val revoked =
                checkNotNull(transactions.execute { revokeBatch(badgeId, causationId, evidenceId, actor) })
            total += revoked
        } while (revoked == batchSize)
        return total
    }

    private fun revokeBatch(
        badgeId: UUID,
        causationId: UUID,
        evidenceId: UUID,
        actor: RevocationActor,
    ): Int =
        store
            .lockActiveAwards(badgeId, batchSize)
            .onEach { awardId ->
                val reason = BadgeRevocationReason.DEFINITION_DEACTIVATED
                revokeBadge.revoke(BadgeRevocationRequest(newId(), awardId, reason, evidenceId, causationId), actor)
            }.size
}

/**
 * `badge.award.revoked.v1` (common-contracts 1.7.0, envelope 1.6.0). Keeps the granted event's source, subject and
 * key. Carries no free text, evidence ID or definition attribute such as code, visibility or rarity.
 */
internal fun badgeRevokedEvent(award: BadgeAward): RewardResultEvent {
    val revocation = checkNotNull(award.revocation)
    val awardId = award.grant.awardId
    val time = revocation.revokedAt.toString()
    val envelope =
        buildMap {
            put("specversion", "1.0")
            put("id", revocation.eventId)
            put("type", BADGE_AWARD_REVOKED_TYPE)
            put("source", "/badge-service")
            put("subject", "award/$awardId")
            put("time", time)
            put("datacontenttype", "application/json")
            put("dataschema", "urn:team-jegl:contracts:badge-service:event:$BADGE_AWARD_REVOKED_TYPE")
            put("partitionkey", awardId)
            revocation.causationId?.let { put("causationid", it) }
            put(
                "data",
                mapOf(
                    "awardId" to awardId,
                    "badgeId" to award.grant.badgeId,
                    "userId" to award.grant.userId,
                    "version" to 2,
                    "revocationId" to revocation.revocationId,
                    "reasonCode" to revocation.reason.name,
                    "revokedAt" to time,
                ),
            )
        }
    return RewardResultEvent(revocation.eventId, BADGE_AWARD_TOPIC, awardId, revocation.revokedAt, envelope)
}
