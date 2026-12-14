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
)
