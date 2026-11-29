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
    ): Map<String, Any?> {
        val summary = rewards.summary(parseId(checkNotNull(jwt.subject)))
        return buildMap {
            put("userId", summary.userId)
            put("totalExperience", summary.totalExperience)
            // D-B05 is undecided, so without a configured policy the three level fields are omitted.
            summary.level?.let {
                put("level", it.level)
                put("levelPolicyVersion", it.policyVersion)
                put("nextLevelRequiredTotalExperience", it.nextLevelRequiredTotalExperience)
            }
            put("pointBalance", summary.pointBalance)
        }
    }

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

    @GetMapping("/api/v1/level-policy")
    fun levelPolicy(): Map<String, Any> {
        val policy = rewards.levelPolicy()
        return mapOf("version" to policy.version, "maxLevel" to policy.maxLevel, "levels" to policy.levels)
    }

    @PostMapping("/api/v1/point-debits")
    @ResponseStatus(HttpStatus.CREATED)
    fun debit(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @RequestBody body: DebitRequest,
    ) = rewards
        .apply(
            Mutation(
                parseId(key),
                checkNotNull(jwt.subject),
                parseId(body.userId),
                Change.POINT_DEBIT,
                body.amount,
                Source(body.reason.type, parseId(body.reason.id)),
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
            put("amount", mutation.amount)
            put("createdAt", createdAt)
            if (mutation.change.asset == Asset.EXPERIENCE) {
                put("totalExperienceAfter", balanceAfter)
            } else {
                put("direction", if (mutation.delta > 0) "CREDIT" else "DEBIT")
                put("balanceAfter", balanceAfter)
            }
        }
}

data class DebitRequest(
    val userId: String,
    val amount: Long,
    val reason: SourceRequest,
)

data class SourceRequest(
    val type: String,
    val id: String,
)
