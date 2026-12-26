package com.github.teamjegl.reward.domain

import java.time.Instant
import java.util.UUID

data class TitleGrant(
    val idempotencyKey: UUID,
    val userId: UUID,
    val titleId: UUID,
) {
    init {
        requireUuidV7(userId)
        requireUuidV7(titleId)
    }
}

data class TitleAward(
    val id: UUID,
    val grant: TitleGrant,
    val grantedAt: Instant,
    /** Set once when the award reaches its terminal state. A revoked award is never reused. */
    val revocation: TitleRevocation? = null,
)

/** Reason codes of `title.award.revoked.v1`. Free text is never published. */
enum class TitleRevocationReason {
    OPERATOR_REVOKED,
    POLICY_VIOLATION,
    DEFINITION_DEACTIVATED,
}

/**
 * Revokes one award. [revocationId] is the caller's idempotency key: retries of the same request reuse it,
 * and it is published as `data.revocationId`. [evidenceId] (sanction, verdict and so on) is required (D-V41-59) and is
 * kept only in the audit record.
 */
data class TitleRevocationRequest(
    val revocationId: UUID,
    val awardId: UUID,
    val reason: TitleRevocationReason,
    val evidenceId: UUID,
    val causationId: UUID? = null,
) {
    init {
        listOf(revocationId, awardId, evidenceId).forEach(::requireUuidV7)
        causationId?.let(::requireUuidV7)
        require(reason != TitleRevocationReason.DEFINITION_DEACTIVATED || causationId != null) {
            "A definition deactivation revocation needs its causation ID"
        }
    }
}

data class TitleRevocation(
    val revocationId: UUID,
    val reason: TitleRevocationReason,
    val revokedAt: Instant,
    val eventId: UUID,
    val causationId: UUID?,
)
