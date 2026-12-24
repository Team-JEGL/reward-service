package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.BadgeDefinitionStore
import com.github.teamjegl.reward.domain.AdminBadge
import com.github.teamjegl.reward.domain.BadgeDraft
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionStatus
import com.github.teamjegl.reward.domain.Rarity
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import tools.jackson.core.type.TypeReference
import tools.jackson.databind.ObjectMapper
import java.sql.ResultSet
import java.sql.Types
import java.util.UUID

@Repository
class JdbcBadgeDefinitionStore(
    private val db: JdbcClient,
    private val json: ObjectMapper,
) : BadgeDefinitionStore {
    override fun insert(draft: BadgeDraft): AdminBadge? =
        db
            .sql(
                """
                INSERT INTO badge_definition (id, code, names, status, condition_visibility, launch_flag,
                    max_award_count, rarity)
                VALUES (:id, :code, :names::jsonb, :status, :visibility, :launched, :limit, :rarity)
                ON CONFLICT DO NOTHING
                RETURNING *
                """.trimIndent(),
            ).param("id", draft.badgeId)
            .param("code", draft.code)
            .param("names", json.writeValueAsString(draft.names))
            .param("status", draft.status.name)
            .param("visibility", draft.conditionVisibility.name)
            .param("launched", draft.launchFlag)
            .param("limit", draft.maxAwardCount, Types.INTEGER)
            .param("rarity", draft.rarity.name)
            .query { row, _ -> admin(row) }
            .optional()
            .orElse(null)

    private fun admin(row: ResultSet): AdminBadge =
        AdminBadge(
            row.getObject("id", UUID::class.java),
            row.getString("code"),
            json.readValue(row.getString("names"), names),
            DefinitionStatus.valueOf(row.getString("status")),
            ConditionVisibility.valueOf(row.getString("condition_visibility")),
            row.getBoolean("launch_flag"),
            row.getObject("max_award_count") as Int?,
            Rarity.valueOf(row.getString("rarity")),
        )

    private companion object {
        val names = object : TypeReference<Map<String, String>>() {}
    }
}
