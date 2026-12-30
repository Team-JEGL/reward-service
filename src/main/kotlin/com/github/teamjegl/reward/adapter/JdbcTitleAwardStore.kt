package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.TitleAwardStore
import com.github.teamjegl.reward.domain.DefinitionExposure
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.TitleRevocation
import com.github.teamjegl.reward.domain.TitleRevocationReason
import com.github.teamjegl.reward.domain.TitleRevocationRequest
import com.github.teamjegl.reward.domain.newId
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.time.OffsetDateTime
import java.util.UUID

@Repository
class JdbcTitleAwardStore(
    private val db: JdbcClient,
) : TitleAwardStore {
    override fun insert(grant: TitleGrant): TitleAward? =
        db
            .sql(
                """
                INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                SELECT :id, id, :user, :key, clock_timestamp()
                FROM title_definition
                WHERE id = :title AND status = 'ACTIVE'
                FOR SHARE
                ON CONFLICT DO NOTHING
                RETURNING *
                """.trimIndent(),
            ).param("id", newId())
            .param("title", grant.titleId)
            .param("user", grant.userId)
            .param("key", grant.idempotencyKey)
            .query { row, _ -> award(row) }
            .optional()
            .orElse(null)

    override fun exposure(titleId: UUID): DefinitionExposure? = db.definitionExposure(DefinitionKind.TITLE, titleId)

    override fun findByKey(key: UUID): TitleAward? = findOne("idempotency_key", key)

    override fun findById(id: UUID): TitleAward? = findOne("id", id)

    override fun findByRevocationId(revocationId: UUID): TitleAward? = findOne("revocation_id", revocationId)

    override fun revoke(request: TitleRevocationRequest): TitleAward? =
        db
            .sql(
                """
                UPDATE title_award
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

    override fun deactivate(titleId: UUID): Boolean =
        db
            .sql("UPDATE title_definition SET status = 'INACTIVE' WHERE id = :id")
            .param("id", titleId)
            .update() == 1

    override fun lockActiveAwards(
        titleId: UUID,
        limit: Int,
    ): List<UUID> =
        db
            .sql(
                """
                SELECT id FROM title_award
                WHERE title_id = :title AND revoked_at IS NULL
                ORDER BY id LIMIT :limit FOR UPDATE
                """.trimIndent(),
            ).param("title", titleId)
            .param("limit", limit)
            .query { row, _ -> row.getObject("id", UUID::class.java) }
            .list()

    private fun findOne(
        column: String,
        value: UUID,
    ): TitleAward? =
        db
            .sql("SELECT * FROM title_award WHERE $column = :value")
            .param("value", value)
            .query { row, _ -> award(row) }
            .optional()
            .orElse(null)

    private fun award(row: ResultSet): TitleAward =
        TitleAward(
            row.getObject("id", UUID::class.java),
            TitleGrant(
                row.getObject("idempotency_key", UUID::class.java),
                row.getObject("user_id", UUID::class.java),
                row.getObject("title_id", UUID::class.java),
            ),
            row.getObject("granted_at", OffsetDateTime::class.java).toInstant(),
            row.getObject("revocation_id", UUID::class.java)?.let { revocationId ->
                TitleRevocation(
                    revocationId,
                    TitleRevocationReason.valueOf(row.getString("reason_code")),
                    row.getObject("revoked_at", OffsetDateTime::class.java).toInstant(),
                    row.getObject("revocation_event_id", UUID::class.java),
                    row.getObject("causation_id", UUID::class.java),
                )
            },
        )
}
