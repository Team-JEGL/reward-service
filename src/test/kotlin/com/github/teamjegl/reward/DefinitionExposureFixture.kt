package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.jdbc.core.simple.JdbcClient
import java.sql.Types
import java.util.UUID

/** Definition rows and Outbox records of one test schema. Codes are fake values only. */
internal class DefinitionExposureFixture(
    private val db: JdbcClient,
) {
    private var codes = 0

    fun clear() {
        db
            .sql(
                "TRUNCATE badge_award, badge_definition, title_award, title_definition, outbox_event, " +
                    "admin_audit_record, definition_exposure_republish",
            ).update()
    }

    fun nextCode(kind: DefinitionKind) = "${kind.name.first()}XX${++codes}"

    fun define(
        kind: DefinitionKind,
        status: String = "ACTIVE",
        visibility: String = "PUBLIC",
        launched: Boolean = true,
        code: String? = nextCode(kind),
        id: UUID = newId(),
    ): UUID {
        val (columns, values) =
            if (kind == DefinitionKind.TITLE) ", text_style_key" to ", 'ink'" else "" to ""
        db
            .sql(
                """
                INSERT INTO ${table(kind)} (id, status, condition_visibility, launch_flag, code, names$columns)
                VALUES (:id, :status, :visibility, :launched, :code, '{"en":"Fake"}'$values)
                """.trimIndent(),
            ).param("id", id)
            .param("status", status)
            .param("visibility", visibility)
            .param("launched", launched)
            .param("code", code, Types.VARCHAR)
            .update()
        return id
    }

    fun set(
        kind: DefinitionKind,
        id: UUID,
        assignment: String,
    ) = db.sql("UPDATE ${table(kind)} SET $assignment WHERE id = ?").param(id).update()

    fun table(kind: DefinitionKind) = "${kind.name.lowercase()}_definition"

    fun type(kind: DefinitionKind) = "${kind.name.lowercase()}.award.definition-exposure-changed.v1"

    /** State events in Outbox order, verified against the contract. */
    fun stateEvents(kind: DefinitionKind): List<JsonNode> =
        db
            .sql("SELECT * FROM outbox_event WHERE lane = ? ORDER BY sequence_number")
            .param("${kind.name}_EXPOSURE")
            .query { row, _ ->
                ConsumerRecord(row.getString("topic"), 0, 0, row.getString("partition_key"), row.getString("payload"))
            }.list()
            .map { record ->
                record.headers().add("content-type", "application/cloudevents+json".toByteArray())
                val event =
                    RewardEventContract.verify(
                        record,
                        type(kind),
                        "${kind.name.lowercase()}-definition",
                        null,
                        null,
                    )
                check(RewardEventContract.fieldsAgree(RewardEventContract.schema(type(kind)), event))
                event
            }

    fun grantEvents(kind: DefinitionKind): List<JsonNode> {
        val type = "${kind.name.lowercase()}.award.granted.v1"
        return db
            .sql("SELECT payload FROM outbox_event WHERE lane = 'DEFAULT' ORDER BY sequence_number")
            .query(String::class.java)
            .list()
            .map(RewardEventContract.json::readTree)
            .filter { it.path("type").asText() == type }
            .onEach { check(RewardEventContract.validate(type, it).isEmpty()) }
    }

    fun markRelayed() = db.sql("UPDATE outbox_event SET published_at = now() WHERE published_at IS NULL").update()
}

internal fun JsonNode.visibility(): String = at("/data/visibility").asText()

internal fun JsonNode.version(): Long = at("/data/version").asLong()
