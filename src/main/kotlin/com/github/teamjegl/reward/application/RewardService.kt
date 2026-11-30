package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.LedgerEntry
import com.github.teamjegl.reward.domain.LedgerPage
import com.github.teamjegl.reward.domain.LevelPolicy
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.RewardFailure
import com.github.teamjegl.reward.domain.RewardSummary
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.parseId
import com.github.teamjegl.reward.domain.valid
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Base64
import java.util.UUID

@Service
class RewardService(
    private val store: RewardStore,
    settings: LevelPolicySettings,
    private val resultEvents: RewardResultEvents,
) {
    private val policy: LevelPolicy? = settings.policy()

    @Transactional
    fun apply(mutation: Mutation): LedgerEntry = apply(mutation, null)

    @Transactional
    fun applyCompletionExperience(
        mutation: Mutation,
        completion: CompletionReward,
    ): LedgerEntry = apply(mutation, completion)

    private fun apply(
        mutation: Mutation,
        completion: CompletionReward?,
    ): LedgerEntry {
        val previous = store.lockRequest(mutation)
        if (previous != null) {
            if (previous.mutation != mutation) throw RewardFailure("IDEMPOTENCY_KEY_MISMATCH")
            return previous
        }
        val balance = store.lockAccount(mutation.userId, mutation.change.asset)
        val updated = add(balance, mutation.delta)
        if (updated < 0) throw RewardFailure("REWARD_POINT_INSUFFICIENT_BALANCE")
        val entry = LedgerEntry(newId(), mutation, updated, Instant.now().truncatedTo(ChronoUnit.MILLIS))
        store.save(entry)
        if (completion != null) resultEvents.record(completion, entry, balance, policy)
        return entry
    }

    fun summary(userId: UUID): RewardSummary {
        val balances = store.summary(userId)
        return balances.copy(level = policy?.standing(balances.totalExperience))
    }

    fun levelPolicy(): LevelPolicy = policy ?: throw RewardFailure("REWARD_LEVEL_POLICY_UNCONFIGURED")

    fun page(
        userId: UUID,
        asset: Asset,
        cursor: String?,
        limit: Int,
    ): LedgerPage {
        valid(limit in 1..100)
        val rows = store.entries(userId, asset, cursor?.let(::decode), limit + 1)
        val hasNext = rows.size > limit
        val items = rows.take(limit)
        return LedgerPage(items, if (hasNext) encode(items.last().id) else null, hasNext)
    }

    private fun add(
        balance: Long,
        delta: Long,
    ): Long =
        try {
            Math.addExact(balance, delta)
        } catch (_: ArithmeticException) {
            throw RewardFailure("REWARD_BALANCE_OVERFLOW")
        }

    private fun encode(id: UUID): String {
        val bytes = id.toString().toByteArray(Charsets.US_ASCII)
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
    }

    private fun decode(cursor: String): UUID =
        try {
            valid(cursor.length == 48)
            parseId(String(Base64.getUrlDecoder().decode(cursor), Charsets.US_ASCII))
        } catch (_: IllegalArgumentException) {
            throw RewardFailure("PAGINATION_CURSOR_INVALID")
        } catch (_: RewardFailure) {
            throw RewardFailure("PAGINATION_CURSOR_INVALID")
        }
}
