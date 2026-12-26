package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.requireUuidV7
import org.springframework.beans.factory.annotation.Value
import org.springframework.dao.DuplicateKeyException
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.time.Instant
import java.util.UUID

internal const val BADGE_AWARD_REVOKED_TYPE = "badge.award.revoked.v1"
const val BADGE_AWARD_REVOKED_ACTION = "BADGE_AWARD_REVOKED"
const val BADGE_REVOCATION_FLAG = "reward.badge.revocation.enabled"

class BadgeAwardNotFound : RuntimeException("Badge award does not exist")

class BadgeRevocationMismatch : RuntimeException("Badge revocation changed for an existing revocation ID")

class BadgeRevocationDisabled : RuntimeException("Badge revocation is disabled")

/**
 * Gate for badge revocation and its `badge.award.revoked.v1` publication. Default OFF: only an explicit `true` turns
 * it on, and a missing or malformed value stays OFF (V41-C2). Turn it on only after the user-service revocation
 * consumer (DL-U03) is deployed and its own flag (`USER_BADGE_REVOCATION_CONSUMER_ENABLED`, default OFF) is on; until
 * then user-service commits the revocation without applying it and the event is lost.
 */
@Component
class BadgeRevocationFlag(
    @Value("\${$BADGE_REVOCATION_FLAG:false}") raw: String,
) {
    val enabled: Boolean = raw.trim() == "true"
}

/** V41-C2 administrator audit record. Holds codes and IDs only; the evidence ID never leaves this record. */
data class AdminAuditRecord(
    val id: UUID,
    val actorType: String,
    val actorId: UUID,
    val action: String,
    val targetNamespace: String,
    val targetType: String,
    val targetId: String,
    val reason: String,
    val beforeState: String?,
    val afterState: String?,
    val evidenceId: UUID?,
    val requestId: UUID,
    val correlationId: UUID,
    val time: Instant,
)

interface AdminAuditStore {
    fun append(record: AdminAuditRecord)

    fun find(
        action: String,
        targetType: String,
        targetId: String,
    ): AdminAuditRecord?
}

/** Who asked for a revocation and the request boundary ID, both recorded in the audit record. */
data class BadgeRevocationActor(
    val userId: UUID,
    val requestId: UUID,
) {
    init {
        requireUuidV7(userId)
        requireUuidV7(requestId)
    }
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
        actor: BadgeRevocationActor,
    ): BadgeAward {
        if (!flag.enabled) throw BadgeRevocationDisabled()
        return checkNotNull(transactions.execute { revokeInTransaction(request, actor) })
    }

    private fun revokeInTransaction(
        request: BadgeRevocationRequest,
        actor: BadgeRevocationActor,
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
        actor: BadgeRevocationActor,
    ) {
        val revocation = checkNotNull(award.revocation)
        outbox.append(badgeRevokedEvent(award))
        audit.append(
            AdminAuditRecord(
                id = revocation.eventId,
                actorType = "USER",
                actorId = actor.userId,
                action = BADGE_AWARD_REVOKED_ACTION,
                targetNamespace = "reward",
                targetType = "badge-award",
                targetId = award.grant.awardId.toString(),
                reason = revocation.reason.name,
                beforeState = "AWARD_ACTIVE",
                afterState = "AWARD_REVOKED",
                evidenceId = request.evidenceId,
                requestId = actor.requestId,
                // The flow's first event is the revocation event itself.
                correlationId = revocation.eventId,
                time = revocation.revokedAt,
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
        val evidence = audit.find(BADGE_AWARD_REVOKED_ACTION, "badge-award", existing.grant.awardId.toString())
        val same =
            existing.grant.awardId == request.awardId && revocation.reason == request.reason &&
                revocation.causationId == request.causationId && evidence?.evidenceId == request.evidenceId
        if (!same) throw BadgeRevocationMismatch()
        return existing
    }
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
