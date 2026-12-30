package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeRevocation
import com.github.teamjegl.reward.domain.BadgeRevocationReason
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.DefinitionExposure
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.newId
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
    override fun insert(grant: BadgeGrant): BadgeAward? {
        // Keep the limit check and sequence allocation serialized until the award and outbox commit.
        db
            .sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
            .param("key", "badge-award:${grant.userId}:${grant.badgeId}")
            .query { _, _ -> Unit }
            .single()

        db
            .sql("INSERT INTO badge_definition (id) VALUES (?) ON CONFLICT (id) DO NOTHING")
            .param(grant.badgeId)
            .update()

        return db
            .sql(
                """
                INSERT INTO badge_award (id, badge_id, user_id, tier, visibility, source_type, source_id,
                    award_sequence, granted_at)
                SELECT :id, :badge, :user, :tier, :visibility, :sourceType, :source,
                    history.last_sequence + 1, clock_timestamp()
                FROM badge_definition AS definition
                CROSS JOIN (
                    SELECT count(*) FILTER (WHERE revoked_at IS NULL) AS award_count,
                        COALESCE(MAX(award_sequence), 0) AS last_sequence
                    FROM badge_award WHERE user_id = :user AND badge_id = :badge
                ) AS history
                WHERE definition.id = :badge AND definition.deactivated_at IS NULL
                    AND (definition.max_award_count IS NULL OR history.award_count < definition.max_award_count)
                FOR SHARE OF definition
                ON CONFLICT (id) DO NOTHING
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

    override fun launched(badgeId: UUID): Boolean =
        db
            .sql("SELECT COALESCE((SELECT launch_flag FROM badge_definition WHERE id = :id), TRUE)")
            .param("id", badgeId)
            .query(Boolean::class.javaObjectType)
            .single()

    override fun exposure(badgeId: UUID): DefinitionExposure? = db.definitionExposure(DefinitionKind.BADGE, badgeId)

    override fun find(awardId: UUID): BadgeAward? = findOne("id", awardId)

    override fun findByRevocationId(revocationId: UUID): BadgeAward? = findOne("revocation_id", revocationId)

    override fun revoke(request: BadgeRevocationRequest): BadgeAward? =
        db
            .sql(
                """
                UPDATE badge_award
                SET revocation_id = :revocation, reason_code = :reason, revoked_at = clock_timestamp(),
                    revocation_event_id = :event, causation_id = :causation
                WHERE id = :award AND revoked_at IS NULL
                RETURNING *
                """.trimIndent(),
            ).param("revocation", request.revocationId)
            .param("reason", request.reason.name)
            .param("event", newId())
            .param("causation", request.causationId)
            .param("award", request.awardId)
            .query { row, _ -> award(row) }
            .optional()
            .orElse(null)

    override fun deactivate(badgeId: UUID): Boolean =
        db
            .sql(
                """
                UPDATE badge_definition
                SET status = 'INACTIVE', deactivated_at = COALESCE(deactivated_at, clock_timestamp())
                WHERE id = :id
                """.trimIndent(),
            ).param("id", badgeId)
            .update() == 1

    override fun lockActiveAwards(
        badgeId: UUID,
        limit: Int,
    ): List<UUID> =
        db
            .sql(
                """
                SELECT id FROM badge_award
                WHERE badge_id = :badge AND revoked_at IS NULL
                ORDER BY id LIMIT :limit FOR UPDATE
                """.trimIndent(),
            ).param("badge", badgeId)
            .param("limit", limit)
            .query { row, _ -> row.getObject("id", UUID::class.java) }
            .list()

    private fun findOne(
        column: String,
        value: UUID,
    ): BadgeAward? =
        db
            .sql("SELECT * FROM badge_award WHERE $column = :value")
            .param("value", value)
            .query { row, _ -> award(row) }
            .optional()
            .orElse(null)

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
            row.getObject("revocation_id", UUID::class.java)?.let { revocationId ->
                BadgeRevocation(
                    revocationId,
                    BadgeRevocationReason.valueOf(row.getString("reason_code")),
                    row.getObject("revoked_at", OffsetDateTime::class.java).toInstant(),
                    row.getObject("revocation_event_id", UUID::class.java),
                    row.getObject("causation_id", UUID::class.java),
                )
            },
        )
}
