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
 * `ADMIN_GRANT` and is accepted only by `GrantSystemBadge`, keeping automatic grant paths structurally unable to
 * borrow `ADMIN_GRANT`.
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
)

internal fun requireUuidV7(id: UUID) {
    require(id.version() == 7 && id.variant() == 2) { "Expected an RFC UUIDv7" }
}
