package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.domain.RewardFailure
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import tools.jackson.databind.ObjectMapper
import java.sql.ResultSet
import java.time.OffsetDateTime
import java.util.UUID

@Repository
class JdbcTitleCatalog(
    private val db: JdbcClient,
    private val json: ObjectMapper,
) {
    fun definitions(
        after: UUID?,
        limit: Int,
    ): List<Map<String, Any?>> =
        page(
            """
            SELECT d.*, d.id AS title_id, NULL::uuid AS award_id
            FROM title_definition d WHERE $LISTED
            """.trimIndent(),
            "d.id",
            after,
            limit,
        )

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
            SELECT d.*, a.title_id, a.id AS award_id, a.granted_at, a.revoked_at
            FROM title_award a JOIN title_definition d ON d.id = a.title_id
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
            put("titleId", row.getObject("title_id", UUID::class.java))
            put("appearanceVersion", row.getInt("appearance_version"))
            put("textStyleKey", row.getString("text_style_key"))
            put("themeKey", row.getString("theme_key"))
            put("ornamentKey", row.getString("ornament_key"))
            put("names", json.readTree(row.getString("names")))
            put("rarity", row.getString("rarity"))
            put("status", row.getString("status"))
            if (awardId != null) {
                put("grantedAt", row.getObject("granted_at", OffsetDateTime::class.java).toInstant())
                put("revokedAt", row.getObject("revoked_at", OffsetDateTime::class.java)?.toInstant())
            }
        }
}
