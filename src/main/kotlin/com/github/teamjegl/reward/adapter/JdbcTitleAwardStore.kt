package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.TitleAwardStore
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleGrant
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

    override fun findByKey(key: UUID): TitleAward? =
        db
            .sql("SELECT * FROM title_award WHERE idempotency_key = :key")
            .param("key", key)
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
        )
}
