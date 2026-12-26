package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.domain.RewardFailure
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import tools.jackson.databind.ObjectMapper
import java.sql.ResultSet
import java.time.OffsetDateTime
import java.util.UUID

@Repository
class JdbcBadgeCatalog(
    private val db: JdbcClient,
    private val json: ObjectMapper,
) {
    fun definitions(
        after: UUID?,
        limit: Int,
    ): List<Map<String, Any?>> =
        page(
            """
            SELECT d.*, d.id AS badge_id, NULL::uuid AS award_id
            FROM badge_definition d WHERE $LISTED
            """.trimIndent(),
            "d.id",
            after,
            limit,
        )

    /**
     * Whether [badgeId] may be a public reward: the public listing condition, nothing else. A hidden, inactive,
     * unlaunched and unknown definition all take the same single primary-key lookup and answer the same false.
     */
    fun rewardEligible(badgeId: UUID): Boolean =
        db
            .sql("SELECT EXISTS (SELECT 1 FROM badge_definition d WHERE d.id = :id AND $LISTED)")
            .param("id", badgeId)
            .query(Boolean::class.javaObjectType)
            .single()

    /**
     * The owner's awards, including revoked ones, which carry `revokedAt` (D-V41-59). Only the owner may see them;
     * no reason, evidence or administrator is returned.
     */
    fun owned(
        userId: UUID,
        after: UUID?,
        limit: Int,
    ): List<Map<String, Any?>> =
        page(
            """
            SELECT d.*, a.badge_id, a.id AS award_id, a.visibility, a.tier, a.granted_at, a.revoked_at
            FROM badge_award a JOIN badge_definition d ON d.id = a.badge_id
            WHERE a.user_id = :userId
            """.trimIndent(),
            "a.id",
            after,
            limit,
        ) { it.param("userId", userId) }

    private fun page(
        baseSql: String,
        key: String,
        after: UUID?,
        limit: Int,
        bind: (JdbcClient.StatementSpec) -> JdbcClient.StatementSpec = { it },
    ): List<Map<String, Any?>> {
        if (after != null) {
            val exists =
                bind(db.sql("SELECT EXISTS ($baseSql AND $key = :after)"))
                    .param("after", after)
                    .query(Boolean::class.javaObjectType)
                    .single()
            if (!exists) throw RewardFailure("PAGINATION_CURSOR_INVALID")
        }
        val seek = if (after == null) "" else " AND $key > :after"
        val query = bind(db.sql("$baseSql$seek ORDER BY $key LIMIT :limit")).param("limit", limit)
        if (after != null) query.param("after", after)
        return query.query { row, _ -> item(row) }.list()
    }

    private fun item(row: ResultSet): Map<String, Any?> =
        buildMap {
            val awardId = row.getObject("award_id", UUID::class.java)
            put("awardId", awardId)
            put("badgeId", row.getObject("badge_id", UUID::class.java))
            put("appearanceVersion", row.getInt("appearance_version"))
            put("themeKey", row.getString("theme_key").takeIf(cdsThemes::contains) ?: "default")
            put("iconAssetRef", row.getString("icon_asset_ref")?.let(json::readTree))
            put("glowStyleKey", row.getString("glow_style_key"))
            put("ornamentKey", row.getString("ornament_key"))
            put("heroArtKey", row.getString("hero_art_key"))
            put("borderStyleKey", row.getString("border_style_key"))
            put("typographyKey", row.getString("typography_key"))
            put("names", json.readTree(row.getString("names")))
            put("rarity", row.getString("rarity"))
            put("status", row.getString("status"))
            if (awardId != null) {
                put("visibility", row.getString("visibility"))
                put("tier", row.getString("tier"))
                put("grantedAt", row.getObject("granted_at", OffsetDateTime::class.java).toInstant())
                put("revokedAt", row.getObject("revoked_at", OffsetDateTime::class.java)?.toInstant())
            }
        }

    private companion object {
        val cdsThemes =
            setOf(
                "default",
                "red",
                "rose",
                "pink",
                "fuchsia",
                "orange",
                "amber",
                "yellow",
                "lime",
                "green",
                "emerald",
                "teal",
                "cyan",
                "sky",
                "blue",
                "indigo",
                "periwinkle",
                "violet",
                "purple",
                "lavender",
                "brown",
                "stone",
                "slate",
                "neutral",
            )
    }
}
