package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.domain.RewardFailure
import com.github.teamjegl.reward.domain.parseId
import com.github.teamjegl.reward.domain.valid
import org.springframework.http.CacheControl
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.util.Base64
import java.util.UUID

@RestController
class BadgeController(
    private val catalog: JdbcBadgeCatalog,
) {
    @GetMapping("/api/v1/badges")
    fun definitions(
        @RequestParam cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): BadgePage = page(cursor, limit, "badgeId", catalog::definitions)

    @GetMapping("/api/v1/badges/me")
    fun owned(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): BadgePage =
        page(cursor, limit, "awardId") { after, size ->
            catalog.owned(parseId(checkNotNull(jwt.subject)), after, size)
        }

    /**
     * Service-only check whether a badge may be a public challenge reward (D-V41-106). Every unusable case answers
     * the same 200 body and headers; the reason is never revealed and the definition code is never returned.
     */
    @GetMapping("/api/v1/internal/badge-reward-eligibility/{badgeId}")
    fun rewardEligibility(
        @PathVariable badgeId: String,
    ): ResponseEntity<BadgeRewardEligibility> {
        valid(canonicalUuid.matches(badgeId))
        val id = UUID.fromString(badgeId)
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .body(BadgeRewardEligibility(id, catalog.rewardEligible(id)))
    }

    private fun page(
        cursor: String?,
        limit: Int,
        key: String,
        fetch: (UUID?, Int) -> List<Map<String, Any?>>,
    ): BadgePage {
        valid(limit in 1..100)
        val rows = fetch(cursor?.let(::decode), limit + 1)
        val items = rows.take(limit)
        val nextCursor =
            if (rows.size > limit) {
                val id = items.last().getValue(key).toString()
                Base64.getUrlEncoder().withoutPadding().encodeToString(id.toByteArray(Charsets.US_ASCII))
            } else {
                null
            }
        return BadgePage(items, nextCursor, nextCursor != null)
    }

    private fun decode(cursor: String): UUID =
        try {
            require(cursor.length == 48)
            val value = String(Base64.getUrlDecoder().decode(cursor), Charsets.US_ASCII)
            UUID.fromString(value).also { require(it.toString() == value) }
        } catch (_: IllegalArgumentException) {
            throw RewardFailure("PAGINATION_CURSOR_INVALID")
        }

    private companion object {
        val canonicalUuid = Regex("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
    }
}

data class BadgeRewardEligibility(
    val badgeId: UUID,
    val eligible: Boolean,
)

data class BadgePage(
    val items: List<Map<String, Any?>>,
    val nextCursor: String?,
    val hasNext: Boolean,
)
