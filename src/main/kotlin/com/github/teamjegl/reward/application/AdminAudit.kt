package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.requireUuidV7
import java.time.Instant
import java.util.UUID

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
data class RevocationActor(
    val userId: UUID,
    val requestId: UUID,
) {
    init {
        requireUuidV7(userId)
        requireUuidV7(requestId)
    }
}

/**
 * The audit record of one award revocation. Its ID is the revocation event ID. The correlation ID is the first event
 * of the flow: the definition deactivation that caused the revocation, or else the revocation event itself.
 */
@Suppress("LongParameterList")
internal fun awardRevocationAudit(
    eventId: UUID,
    action: String,
    targetType: String,
    awardId: UUID,
    reason: String,
    evidenceId: UUID,
    actor: RevocationActor,
    causationId: UUID?,
    time: Instant,
) = AdminAuditRecord(
    id = eventId,
    actorType = "USER",
    actorId = actor.userId,
    action = action,
    targetNamespace = "reward",
    targetType = targetType,
    targetId = awardId.toString(),
    reason = reason,
    beforeState = "AWARD_ACTIVE",
    afterState = "AWARD_REVOKED",
    evidenceId = evidenceId,
    requestId = actor.requestId,
    correlationId = causationId ?: eventId,
    time = time,
)
