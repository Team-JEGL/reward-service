package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.RewardService
import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.Change
import com.github.teamjegl.reward.domain.LedgerEntry
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.Source
import com.github.teamjegl.reward.domain.parseId
import org.springframework.http.HttpStatus
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController

@RestController
class RewardController(
    private val rewards: RewardService,
) {
    @GetMapping("/api/v1/rewards/me")
    fun summary(
        @AuthenticationPrincipal jwt: Jwt,
    ) = rewards.summary(parseId(checkNotNull(jwt.subject)))

    @GetMapping("/api/v1/experience-ledger-entries")
    fun experience(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = page(jwt, Asset.EXPERIENCE, cursor, limit)

    @GetMapping("/api/v1/point-ledger-entries")
    fun points(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = page(jwt, Asset.POINT, cursor, limit)

    @PostMapping("/api/v1/experience-grants")
    @ResponseStatus(HttpStatus.CREATED)
    fun grant(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @RequestBody body: CreditRequest,
    ) = mutate(jwt, key, Change.XP_GRANT, body.userId, body.amount, body.source)

    @PostMapping("/api/v1/point-credits")
    @ResponseStatus(HttpStatus.CREATED)
    fun credit(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @RequestBody body: CreditRequest,
    ) = mutate(jwt, key, Change.POINT_CREDIT, body.userId, body.amount, body.source)

    @PostMapping("/api/v1/point-debits")
    @ResponseStatus(HttpStatus.CREATED)
    fun debit(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @RequestBody body: DebitRequest,
    ) = mutate(jwt, key, Change.POINT_DEBIT, body.userId, body.amount, body.reason)

    @PostMapping("/api/v1/admin/reward-adjustments")
    @ResponseStatus(HttpStatus.CREATED)
    fun adjust(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @RequestBody body: AdjustmentRequest,
    ): Map<String, Any> {
        val change = if (body.asset == Asset.EXPERIENCE) Change.XP_ADJUSTMENT else Change.POINT_ADJUSTMENT
        return mutate(jwt, key, change, body.userId, body.amount, body.reason)
    }

    private fun mutate(
        jwt: Jwt,
        key: String,
        change: Change,
        userId: String,
        amount: Long,
        source: SourceRequest,
    ) = rewards
        .apply(
            Mutation(
                parseId(key),
                checkNotNull(jwt.subject),
                parseId(userId),
                change,
                amount,
                Source(source.type, parseId(source.id)),
            ),
        ).response()

    private fun page(
        jwt: Jwt,
        asset: Asset,
        cursor: String?,
        limit: Int,
    ): Map<String, Any?> {
        val page = rewards.page(parseId(checkNotNull(jwt.subject)), asset, cursor, limit)
        return mapOf(
            "items" to page.items.map { it.response() },
            "nextCursor" to page.nextCursor,
            "hasNext" to page.hasNext,
        )
    }

    private fun LedgerEntry.response(): Map<String, Any> =
        buildMap {
            put("ledgerEntryId", id)
            put("source", mutation.source)
            put("createdAt", createdAt)
            if (mutation.change.asset == Asset.EXPERIENCE) {
                put("amount", mutation.amount)
                put("totalExperienceAfter", balanceAfter)
            } else {
                put("direction", if (mutation.delta > 0) "CREDIT" else "DEBIT")
                put("amount", kotlin.math.abs(mutation.delta))
                put("balanceAfter", balanceAfter)
            }
        }
}

data class CreditRequest(
    val userId: String,
    val amount: Long,
    val source: SourceRequest,
)

data class DebitRequest(
    val userId: String,
    val amount: Long,
    val reason: SourceRequest,
)

data class AdjustmentRequest(
    val userId: String,
    val asset: Asset,
    val amount: Long,
    val reason: SourceRequest,
)

data class SourceRequest(
    val type: String,
    val id: String,
)
