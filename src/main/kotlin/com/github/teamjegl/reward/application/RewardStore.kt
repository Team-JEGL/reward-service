package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.LedgerEntry
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.RewardSummary
import java.util.UUID

interface RewardStore {
    fun lockRequest(mutation: Mutation): LedgerEntry?

    fun lockAccount(
        userId: UUID,
        asset: Asset,
    ): Long

    fun save(entry: LedgerEntry)

    fun summary(userId: UUID): RewardSummary

    fun entries(
        userId: UUID,
        asset: Asset,
        before: UUID?,
        limit: Int,
    ): List<LedgerEntry>
}
