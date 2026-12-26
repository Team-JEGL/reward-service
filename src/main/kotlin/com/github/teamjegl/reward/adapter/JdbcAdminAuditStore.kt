package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.AdminAuditRecord
import com.github.teamjegl.reward.application.AdminAuditStore
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.sql.Types
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

@Repository
class JdbcAdminAuditStore(
    private val db: JdbcClient,
) : AdminAuditStore {
    override fun append(record: AdminAuditRecord) {
        db
            .sql(
                """
                INSERT INTO admin_audit_record (id, actor_type, actor_id, action, target_namespace, target_type,
                    target_id, reason, before_state, after_state, evidence_id, request_id, correlation_id, recorded_at)
                VALUES (:id, :actorType, :actorId, :action, :namespace, :type, :target, :reason, :before, :after,
                    :evidence, :request, :correlation, :time)
                """.trimIndent(),
            ).param("id", record.id)
            .param("actorType", record.actorType)
            .param("actorId", record.actorId)
            .param("action", record.action)
            .param("namespace", record.targetNamespace)
            .param("type", record.targetType)
            .param("target", record.targetId)
            .param("reason", record.reason)
            .param("before", record.beforeState, Types.VARCHAR)
            .param("after", record.afterState, Types.VARCHAR)
            .param("evidence", record.evidenceId, Types.OTHER)
            .param("request", record.requestId)
            .param("correlation", record.correlationId)
            .param("time", record.time.atOffset(ZoneOffset.UTC))
            .update()
    }

    override fun find(
        action: String,
        targetType: String,
        targetId: String,
    ): AdminAuditRecord? =
        db
            .sql(
                """
                SELECT * FROM admin_audit_record
                WHERE target_namespace = 'reward' AND target_type = :type AND target_id = :target AND action = :action
                ORDER BY recorded_at LIMIT 1
                """.trimIndent(),
            ).param("type", targetType)
            .param("target", targetId)
            .param("action", action)
            .query { row, _ -> record(row) }
            .optional()
            .orElse(null)

    private fun record(row: ResultSet) =
        AdminAuditRecord(
            id = row.getObject("id", UUID::class.java),
            actorType = row.getString("actor_type"),
            actorId = row.getObject("actor_id", UUID::class.java),
            action = row.getString("action"),
            targetNamespace = row.getString("target_namespace"),
            targetType = row.getString("target_type"),
            targetId = row.getString("target_id"),
            reason = row.getString("reason"),
            beforeState = row.getString("before_state"),
            afterState = row.getString("after_state"),
            evidenceId = row.getObject("evidence_id", UUID::class.java),
            requestId = row.getObject("request_id", UUID::class.java),
            correlationId = row.getObject("correlation_id", UUID::class.java),
            time = row.getObject("recorded_at", OffsetDateTime::class.java).toInstant(),
        )
}
