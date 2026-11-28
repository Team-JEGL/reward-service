package com.github.teamjegl.reward.domain

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom

enum class Asset { EXPERIENCE, POINT }

enum class Change(
    val asset: Asset,
    val signed: Boolean = false,
) {
    XP_GRANT(Asset.EXPERIENCE),
    POINT_CREDIT(Asset.POINT),
    POINT_DEBIT(Asset.POINT),
    XP_ADJUSTMENT(Asset.EXPERIENCE, true),
    POINT_ADJUSTMENT(Asset.POINT, true),
}

data class Source(
    val type: String,
    val id: UUID,
)

data class Mutation(
    val key: UUID,
    val actor: String,
    val userId: UUID,
    val change: Change,
    val amount: Long,
    val source: Source,
) {
    init {
        valid(amount > 0 || (change.signed && amount < 0))
        valid(source.type.matches(Regex("[A-Z][A-Z0-9_]{0,63}")))
    }

    val delta: Long
        get() = if (change == Change.POINT_DEBIT) -amount else amount
}

data class LedgerEntry(
    val id: UUID,
    val mutation: Mutation,
    val balanceAfter: Long,
    val createdAt: Instant,
)

data class RewardSummary(
    val userId: UUID,
    val totalExperience: Long,
    val pointBalance: Long,
)

data class LedgerPage(
    val items: List<LedgerEntry>,
    val nextCursor: String?,
    val hasNext: Boolean,
)

class RewardFailure(
    val code: String,
) : RuntimeException(code)

fun valid(condition: Boolean) {
    if (!condition) throw RewardFailure("VALIDATION_FAILED")
}

private val uuid7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

fun isUuid7(value: String?) = value != null && uuid7.matches(value)

fun parseId(value: String): UUID {
    valid(isUuid7(value))
    return UUID.fromString(value)
}

fun newId(): UUID {
    val random = ThreadLocalRandom.current()
    val high = (System.currentTimeMillis() shl 16) or 0x7000L or random.nextLong(0x1000)
    val low = random.nextLong().ushr(2) or Long.MIN_VALUE
    return UUID(high, low)
}
