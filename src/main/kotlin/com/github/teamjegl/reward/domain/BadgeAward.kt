package com.github.teamjegl.reward.domain

import java.time.Instant
import java.util.UUID

enum class BadgeVisibility { PUBLIC, HIDDEN }

enum class BadgeSourceType { CHALLENGE_COMPLETION, LEVEL_INCREASE, ADMIN_GRANT }

data class BadgeGrant(
    val awardId: UUID,
    val badgeId: UUID,
    val userId: UUID,
    val tier: String?,
    val visibility: BadgeVisibility,
    val sourceType: BadgeSourceType,
    val sourceId: UUID,
) {
    init {
        listOf(awardId, badgeId, userId, sourceId).forEach(::requireUuidV7)
        require(tier == null || BADGE_TIER_PATTERN.matches(tier))
    }
}

/**
 * Input for a SYSTEM badge grant ([BadgeSourceType.ADMIN_GRANT], D-V41-110). It fixes the source type to
 * `ADMIN_GRANT` and is accepted only by `GrantSystemBadge`. Automatic grant paths are kept away from `ADMIN_GRANT` by
 * entry-point separation and `GrantBadge`'s runtime rejection, not by the type system: a [BadgeGrant] can still be
 * built with `ADMIN_GRANT`.
 */
data class SystemBadgeGrant(
    val awardId: UUID,
    val badgeId: UUID,
    val userId: UUID,
    val tier: String?,
    val visibility: BadgeVisibility,
    val sourceId: UUID,
) {
    init {
        listOf(awardId, badgeId, userId, sourceId).forEach(::requireUuidV7)
        require(tier == null || BADGE_TIER_PATTERN.matches(tier))
    }

    fun toBadgeGrant(): BadgeGrant =
        BadgeGrant(
            awardId = awardId,
            badgeId = badgeId,
            userId = userId,
            tier = tier,
            visibility = visibility,
            sourceType = BadgeSourceType.ADMIN_GRANT,
            sourceId = sourceId,
        )
}

private val BADGE_TIER_PATTERN = Regex("^[a-z0-9]+(-[a-z0-9]+)*$")

data class BadgeAward(
    val grant: BadgeGrant,
    val sequence: Long,
    val grantedAt: Instant,
    /** Set once when the award reaches its terminal state. A revoked award ID is never reused. */
    val revocation: BadgeRevocation? = null,
)

/** Reason codes of `badge.award.revoked.v1`. Free text is never published. */
enum class BadgeRevocationReason {
    OPERATOR_REVOKED,
    POLICY_VIOLATION,
    DEFINITION_DEACTIVATED,
}

/**
 * Revokes one badge award. [revocationId] is the caller's idempotency key and is published as
 * `data.revocationId`. [evidenceId] (sanction, verdict and so on) is required and is kept only in the audit record.
 */
data class BadgeRevocationRequest(
    val revocationId: UUID,
    val awardId: UUID,
    val reason: BadgeRevocationReason,
    val evidenceId: UUID,
    val causationId: UUID? = null,
) {
    init {
        listOf(revocationId, awardId, evidenceId).forEach(::requireUuidV7)
        causationId?.let(::requireUuidV7)
        require(reason != BadgeRevocationReason.DEFINITION_DEACTIVATED || causationId != null) {
            "A definition deactivation revocation needs its causation ID"
        }
    }
}

data class BadgeRevocation(
    val revocationId: UUID,
    val reason: BadgeRevocationReason,
    val revokedAt: Instant,
    val eventId: UUID,
    val causationId: UUID?,
)

internal fun requireUuidV7(id: UUID) {
    require(id.version() == 7 && id.variant() == 2) { "Expected an RFC UUIDv7" }
}
