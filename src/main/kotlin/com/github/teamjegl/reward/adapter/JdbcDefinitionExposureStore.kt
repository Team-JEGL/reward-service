package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.DefinitionExposureRepublishStore
import com.github.teamjegl.reward.application.DefinitionExposureStore
import com.github.teamjegl.reward.application.OutboxLane
import com.github.teamjegl.reward.application.RepublishCursor
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionExposure
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.ExposureVisibility
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.sql.Types
import java.time.OffsetDateTime
import java.util.UUID

@Repository
class JdbcDefinitionExposureStore(
    private val db: JdbcClient,
) : DefinitionExposureStore,
    DefinitionExposureRepublishStore {
    override fun find(
        kind: DefinitionKind,
        id: UUID,
    ): DefinitionExposure? = db.definitionExposure(kind, id)

    override fun page(
        kind: DefinitionKind,
        after: UUID?,
        limit: Int,
    ): List<DefinitionExposure> =
        db
            .sql(
                """
                ${selectExposure(kind)}
                WHERE CAST(:after AS uuid) IS NULL OR d.id > CAST(:after AS uuid)
                ORDER BY d.id LIMIT :limit
                """.trimIndent(),
            ).param("after", after, Types.OTHER)
            .param("limit", limit)
            .query { row, _ -> exposure(row) }
            .list()

    override fun update(
        kind: DefinitionKind,
        id: UUID,
        visibility: ConditionVisibility,
        launched: Boolean,
    ): Boolean =
        db
            .sql(
                "UPDATE ${table(kind)} SET condition_visibility = :visibility, launch_flag = :launched WHERE id = :id",
            ).param("visibility", visibility.name)
            .param("launched", launched)
            .param("id", id)
            .update() == 1

    override fun open(
        kind: DefinitionKind,
        runId: UUID,
    ): RepublishCursor? {
        db
            .sql("INSERT INTO definition_exposure_republish (kind, run_id) VALUES (?, ?) ON CONFLICT DO NOTHING")
            .param(kind.name)
            .param(runId)
            .update()
        return db
            .sql(
                """
                SELECT last_definition_id FROM definition_exposure_republish
                WHERE kind = ? AND run_id = ? AND completed_at IS NULL
                FOR UPDATE
                """.trimIndent(),
            ).param(kind.name)
            .param(runId)
            .query { row, _ -> RepublishCursor(row.getObject("last_definition_id", UUID::class.java)) }
            .optional()
            .orElse(null)
    }

    override fun advance(
        kind: DefinitionKind,
        runId: UUID,
        lastDefinitionId: UUID,
    ) {
        db
            .sql("UPDATE definition_exposure_republish SET last_definition_id = ? WHERE kind = ? AND run_id = ?")
            .param(lastDefinitionId)
            .param(kind.name)
            .param(runId)
            .update()
    }

    override fun complete(
        kind: DefinitionKind,
        runId: UUID,
    ) {
        db
            .sql(
                "UPDATE definition_exposure_republish SET completed_at = clock_timestamp() " +
                    "WHERE kind = ? AND run_id = ?",
            ).param(kind.name)
            .param(runId)
            .update()
    }

    override fun hasPending(lane: OutboxLane): Boolean =
        db
            .sql("SELECT EXISTS (SELECT 1 FROM outbox_event WHERE published_at IS NULL AND lane = ?)")
            .param(lane.name)
            .query(Boolean::class.javaObjectType)
            .single()
}

/** Reads the state and its version from one row, so the pair always belongs together. */
internal fun JdbcClient.definitionExposure(
    kind: DefinitionKind,
    id: UUID,
): DefinitionExposure? =
    sql("${selectExposure(kind)} WHERE d.id = :id")
        .param("id", id)
        .query { row, _ -> exposure(row) }
        .optional()
        .orElse(null)

private fun table(kind: DefinitionKind) = if (kind == DefinitionKind.BADGE) "badge_definition" else "title_definition"

private fun selectExposure(kind: DefinitionKind) =
    "SELECT d.id, ($EXPOSED) AS exposed, d.exposure_version, d.exposure_changed_at FROM ${table(kind)} AS d"

private fun exposure(row: ResultSet) =
    DefinitionExposure(
        row.getObject("id", UUID::class.java),
        if (row.getBoolean("exposed")) ExposureVisibility.PUBLIC else ExposureVisibility.HIDDEN,
        row.getLong("exposure_version"),
        row.getObject("exposure_changed_at", OffsetDateTime::class.java).toInstant(),
    )
