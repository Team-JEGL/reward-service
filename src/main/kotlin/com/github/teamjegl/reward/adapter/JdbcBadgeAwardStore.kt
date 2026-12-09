package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.sql.Types
import java.time.OffsetDateTime
import java.util.UUID

@Repository
class JdbcBadgeAwardStore(
    private val db: JdbcClient,
) : BadgeAwardStore {
    override fun insert(grant: BadgeGrant): BadgeAward? = insert(grant, "(id)")

    override fun insertChallengeAward(grant: BadgeGrant): BadgeAward? =
        insert(grant, "(user_id, badge_id) WHERE source_type = 'CHALLENGE_COMPLETION'")

    private fun insert(
        grant: BadgeGrant,
        conflictTarget: String,
    ): BadgeAward? {
        // Serialize sequence allocation for one user and badge until the award and outbox commit.
        db
            .sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
            .param("key", "badge-award:${grant.userId}:${grant.badgeId}")
            .query { _, _ -> Unit }
            .single()

        return db
            .sql(
                """
                INSERT INTO badge_award (id, badge_id, user_id, tier, visibility, source_type, source_id,
                    award_sequence, granted_at)
                VALUES (:id, :badge, :user, :tier, :visibility, :sourceType, :source,
                    (SELECT COALESCE(MAX(award_sequence), 0) + 1 FROM badge_award
                     WHERE user_id = :user AND badge_id = :badge), clock_timestamp())
                ON CONFLICT $conflictTarget DO NOTHING
                RETURNING *
                """.trimIndent(),
            ).param("id", grant.awardId)
            .param("badge", grant.badgeId)
            .param("user", grant.userId)
            .param("tier", grant.tier, Types.VARCHAR)
            .param("visibility", grant.visibility.name)
            .param("sourceType", grant.sourceType.name)
            .param("source", grant.sourceId)
            .query { row, _ -> award(row) }
            .optional()
            .orElse(null)
    }

    override fun get(awardId: UUID): BadgeAward =
        db
            .sql("SELECT * FROM badge_award WHERE id = :id")
            .param("id", awardId)
            .query { row, _ -> award(row) }
            .single()

    private fun award(row: ResultSet): BadgeAward =
        BadgeAward(
            BadgeGrant(
                row.getObject("id", UUID::class.java),
                row.getObject("badge_id", UUID::class.java),
                row.getObject("user_id", UUID::class.java),
                row.getString("tier"),
                BadgeVisibility.valueOf(row.getString("visibility")),
                BadgeSourceType.valueOf(row.getString("source_type")),
                row.getObject("source_id", UUID::class.java),
            ),
            row.getLong("award_sequence"),
            row.getObject("granted_at", OffsetDateTime::class.java).toInstant(),
        )
}
