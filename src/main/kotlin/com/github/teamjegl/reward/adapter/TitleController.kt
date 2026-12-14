package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.domain.RewardFailure
import com.github.teamjegl.reward.domain.parseId
import com.github.teamjegl.reward.domain.valid
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.util.Base64
import java.util.UUID

@RestController
class TitleController(
    private val catalog: JdbcTitleCatalog,
) {
    @GetMapping("/api/v1/titles")
    fun definitions(
        @RequestParam cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): TitlePage = page(cursor, limit, "titleId", catalog::definitions)

    @GetMapping("/api/v1/titles/me")
    fun owned(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): TitlePage =
        page(cursor, limit, "awardId") { after, size ->
            catalog.owned(parseId(checkNotNull(jwt.subject)), after, size)
        }

    private fun page(
        cursor: String?,
        limit: Int,
        key: String,
        fetch: (UUID?, Int) -> List<Map<String, Any?>>,
    ): TitlePage {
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
        return TitlePage(items, nextCursor, nextCursor != null)
    }

    private fun decode(cursor: String): UUID =
        try {
            require(cursor.length == 48)
            val value = String(Base64.getUrlDecoder().decode(cursor), Charsets.US_ASCII)
            UUID.fromString(value).also { require(it.toString() == value) }
        } catch (_: IllegalArgumentException) {
            throw RewardFailure("PAGINATION_CURSOR_INVALID")
        }
}

data class TitlePage(
    val items: List<Map<String, Any?>>,
    val nextCursor: String?,
    val hasNext: Boolean,
)
