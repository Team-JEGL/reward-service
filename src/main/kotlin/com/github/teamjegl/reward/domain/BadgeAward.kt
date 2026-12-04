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
        require(tier == null || TIER_PATTERN.matches(tier))
    }

    private companion object {
        val TIER_PATTERN = Regex("^[a-z0-9]+(-[a-z0-9]+)*$")
    }
}

data class BadgeAward(
    val grant: BadgeGrant,
    val sequence: Long,
    val grantedAt: Instant,
)

internal fun requireUuidV7(id: UUID) {
    require(id.version() == 7 && id.variant() == 2) { "Expected an RFC UUIDv7" }
}
