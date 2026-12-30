package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.adapter.kafka.RewardOutboxRelay
import com.github.teamjegl.reward.application.BADGE_AWARD_REVOKED_ACTION
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.producer.ProducerRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doReturn
import org.mockito.Mockito.mock
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.CompletableFuture

internal data class RevokedAwardEntry(
    val awardId: UUID,
    val badgeId: UUID,
    val revocationId: UUID,
    val eventId: UUID,
    val reasonCode: String,
    val causationId: UUID?,
)

internal data class RevokedOutboxEntry(
    val rowId: UUID,
    val eventId: UUID,
    val topic: String,
    val partitionKey: String,
    val awardId: UUID,
    val badgeId: UUID,
    val revocationId: UUID,
    val reasonCode: String,
    val causationId: UUID?,
    val published: Boolean,
    val payload: JsonNode,
)

internal data class RevokedAuditEntry(
    val auditId: UUID,
    val awardId: UUID,
    val reasonCode: String,
    val evidenceId: UUID?,
    val actorId: UUID,
    val correlationId: UUID,
)

internal data class BadgeRevocationSnapshot(
    val awards: List<RevokedAwardEntry>,
    val outbox: List<RevokedOutboxEntry>,
    val audits: List<RevokedAuditEntry>,
) {
    val publishedOutboxCount: Int get() = outbox.count { it.published }
    val unpublishedOutboxCount: Int get() = outbox.count { !it.published }

    fun identityByAwardId(): Map<UUID, Pair<UUID, UUID>> =
        awards.associate { it.awardId to (it.revocationId to it.eventId) }

    fun withoutPublicationState(): BadgeRevocationSnapshot =
        copy(outbox = outbox.map { it.copy(published = false) })
}

/**
 * Reconciles revoked badge awards, outbox revocation events (both published and unpublished) and administrator audit
 * records by award ID and revocation identifiers so a missing record and a duplicate record can never cancel out.
 */
internal object BadgeRevocationReconciliation {
    private const val REVOKED_EVENT_TYPE = "badge.award.revoked.v1"
    private const val BADGE_AWARD_TOPIC = "badge.award.events"
    private val json = ObjectMapper()

    fun capture(db: JdbcClient): BadgeRevocationSnapshot =
        BadgeRevocationSnapshot(
            awards = loadRevokedAwards(db),
            outbox = loadRevokedOutbox(db),
            audits = loadRevokedAudits(db),
        )

    fun verify(
        db: JdbcClient,
        expectedAwardIds: Set<UUID>,
    ): BadgeRevocationSnapshot = verify(capture(db), expectedAwardIds)

    fun verify(
        snapshot: BadgeRevocationSnapshot,
        expectedAwardIds: Set<UUID>,
    ): BadgeRevocationSnapshot {
        verifyPerStoreUniqueness(snapshot)
        verifyIdentifierSets(snapshot, expectedAwardIds)
        verifyMetadataSets(snapshot)
        return snapshot
    }

    fun activeAwardIds(
        db: JdbcClient,
        badgeId: UUID,
    ): Set<UUID> =
        db
            .sql("SELECT id FROM badge_award WHERE badge_id = :badge AND revoked_at IS NULL")
            .param("badge", badgeId)
            .query { row, _ -> row.getObject("id", UUID::class.java) }
            .list()
            .toSet()

    /** Publishes all currently pending outbox records through [RewardOutboxRelay] so published_at becomes non-null. */
    fun relayPending(
        db: JdbcClient,
        transactionManager: PlatformTransactionManager,
    ): Int {
        val pending =
            db
                .sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL")
                .query(Int::class.java)
                .single()
        if (pending == 0) return 0

        @Suppress("UNCHECKED_CAST")
        val kafka = mock(KafkaTemplate::class.java) as KafkaTemplate<String, String>
        doReturn(CompletableFuture.completedFuture(null)).`when`(kafka).send(any<ProducerRecord<String, String>>())
        val relay = RewardOutboxRelay(db, kafka)
        repeat(pending) {
            TransactionTemplate(transactionManager).executeWithoutResult { relay.publish() }
        }
        return pending
    }

    private fun verifyPerStoreUniqueness(snapshot: BadgeRevocationSnapshot) {
        assertExactlyOnePerId("revoked badge_award.id", snapshot.awards.map { it.awardId })
        assertExactlyOnePerId("revoked badge_award.revocation_id", snapshot.awards.map { it.revocationId })
        assertExactlyOnePerId("revoked badge_award.revocation_event_id", snapshot.awards.map { it.eventId })

        assertExactlyOnePerId("outbox revoked awardId", snapshot.outbox.map { it.awardId })
        assertExactlyOnePerId("outbox revoked revocationId", snapshot.outbox.map { it.revocationId })
        assertExactlyOnePerId("outbox revoked eventId", snapshot.outbox.map { it.eventId })
        assertExactlyOnePerId("outbox revoked row id", snapshot.outbox.map { it.rowId })

        assertExactlyOnePerId("audit target awardId", snapshot.audits.map { it.awardId })
        assertExactlyOnePerId("audit record id", snapshot.audits.map { it.auditId })

        snapshot.outbox.forEach { entry ->
            assertThat(entry.rowId).describedAs("outbox row id matches event id").isEqualTo(entry.eventId)
            assertThat(entry.topic).describedAs("outbox topic").isEqualTo(BADGE_AWARD_TOPIC)
            assertThat(entry.partitionKey)
                .describedAs("outbox partition key matches awardId")
                .isEqualTo(entry.awardId.toString())
        }
    }

    private fun verifyIdentifierSets(
        snapshot: BadgeRevocationSnapshot,
        expectedAwardIds: Set<UUID>,
    ) {
        val awardIds = snapshot.awards.map { it.awardId }.toSet()
        val outboxAwardIds = snapshot.outbox.map { it.awardId }.toSet()
        val auditAwardIds = snapshot.audits.map { it.awardId }.toSet()

        assertZeroBidirectionalDiff("expected awards", expectedAwardIds, "revoked awards", awardIds)
        assertZeroBidirectionalDiff("revoked awards", awardIds, "outbox revoked events", outboxAwardIds)
        assertZeroBidirectionalDiff("revoked awards", awardIds, "revocation audits", auditAwardIds)
        assertZeroBidirectionalDiff("outbox revoked events", outboxAwardIds, "revocation audits", auditAwardIds)

        assertZeroBidirectionalDiff(
            "revoked awards (revocationId)",
            snapshot.awards.map { it.revocationId }.toSet(),
            "outbox revoked events (revocationId)",
            snapshot.outbox.map { it.revocationId }.toSet(),
        )
        assertZeroBidirectionalDiff(
            "revoked awards (awardId, revocationId)",
            snapshot.awards.map { it.awardId to it.revocationId }.toSet(),
            "outbox revoked events (awardId, revocationId)",
            snapshot.outbox.map { it.awardId to it.revocationId }.toSet(),
        )

        val awardEventPairs = snapshot.awards.map { it.awardId to it.eventId }.toSet()
        val outboxEventPairs = snapshot.outbox.map { it.awardId to it.eventId }.toSet()
        val auditEventPairs = snapshot.audits.map { it.awardId to it.auditId }.toSet()
        assertZeroBidirectionalDiff("revoked awards (awardId, eventId)", awardEventPairs, "outbox", outboxEventPairs)
        assertZeroBidirectionalDiff("revoked awards (awardId, eventId)", awardEventPairs, "audits", auditEventPairs)
        assertZeroBidirectionalDiff("outbox (awardId, eventId)", outboxEventPairs, "audits", auditEventPairs)
    }

    private fun verifyMetadataSets(snapshot: BadgeRevocationSnapshot) {
        assertZeroBidirectionalDiff(
            "revoked awards (awardId, badgeId)",
            snapshot.awards.map { it.awardId to it.badgeId }.toSet(),
            "outbox revoked events (awardId, badgeId)",
            snapshot.outbox.map { it.awardId to it.badgeId }.toSet(),
        )
        assertZeroBidirectionalDiff(
            "revoked awards (awardId, reasonCode)",
            snapshot.awards.map { it.awardId to it.reasonCode }.toSet(),
            "outbox (awardId, reasonCode)",
            snapshot.outbox.map { it.awardId to it.reasonCode }.toSet(),
        )
        assertZeroBidirectionalDiff(
            "revoked awards (awardId, reasonCode)",
            snapshot.awards.map { it.awardId to it.reasonCode }.toSet(),
            "audits (awardId, reasonCode)",
            snapshot.audits.map { it.awardId to it.reasonCode }.toSet(),
        )
        assertZeroBidirectionalDiff(
            "revoked awards (awardId, causationId)",
            snapshot.awards.map { it.awardId to it.causationId }.toSet(),
            "outbox (awardId, causationId)",
            snapshot.outbox.map { it.awardId to it.causationId }.toSet(),
        )
        assertZeroBidirectionalDiff(
            "revoked awards (awardId, correlationId)",
            snapshot.awards.map { it.awardId to (it.causationId ?: it.eventId) }.toSet(),
            "audits (awardId, correlationId)",
            snapshot.audits.map { it.awardId to it.correlationId }.toSet(),
        )
    }

    private fun loadRevokedAwards(db: JdbcClient): List<RevokedAwardEntry> =
        db
            .sql(
                """
                SELECT id, badge_id, revocation_id, revocation_event_id, reason_code, causation_id
                FROM badge_award
                WHERE revoked_at IS NOT NULL
                ORDER BY id
                """.trimIndent(),
            ).query { row, _ ->
                RevokedAwardEntry(
                    awardId = row.getObject("id", UUID::class.java),
                    badgeId = row.getObject("badge_id", UUID::class.java),
                    revocationId = row.getObject("revocation_id", UUID::class.java),
                    eventId = row.getObject("revocation_event_id", UUID::class.java),
                    reasonCode = row.getString("reason_code"),
                    causationId = row.getObject("causation_id", UUID::class.java),
                )
            }.list()

    private fun loadRevokedOutbox(db: JdbcClient): List<RevokedOutboxEntry> =
        db
            .sql(
                """
                SELECT id, topic, partition_key, payload, published_at IS NOT NULL AS published
                FROM outbox_event
                WHERE payload::jsonb ->> 'type' = :eventType
                ORDER BY sequence_number
                """.trimIndent(),
            ).param("eventType", REVOKED_EVENT_TYPE)
            .query { row, _ ->
                val node = json.readTree(row.getString("payload"))
                val causation =
                    node
                        .path("causationid")
                        .takeUnless { it.isMissingNode || it.isNull }
                        ?.asText()
                        ?.let(UUID::fromString)
                RevokedOutboxEntry(
                    rowId = row.getObject("id", UUID::class.java),
                    eventId = UUID.fromString(node.path("id").asText()),
                    topic = row.getString("topic"),
                    partitionKey = row.getString("partition_key"),
                    awardId = UUID.fromString(node.at("/data/awardId").asText()),
                    badgeId = UUID.fromString(node.at("/data/badgeId").asText()),
                    revocationId = UUID.fromString(node.at("/data/revocationId").asText()),
                    reasonCode = node.at("/data/reasonCode").asText(),
                    causationId = causation,
                    published = row.getBoolean("published"),
                    payload = node,
                )
            }.list()

    private fun loadRevokedAudits(db: JdbcClient): List<RevokedAuditEntry> =
        db
            .sql(
                """
                SELECT id, target_id, reason, evidence_id, actor_id, correlation_id
                FROM admin_audit_record
                WHERE action = :action AND target_namespace = 'reward' AND target_type = 'badge-award'
                ORDER BY recorded_at, id
                """.trimIndent(),
            ).param("action", BADGE_AWARD_REVOKED_ACTION)
            .query { row, _ ->
                RevokedAuditEntry(
                    auditId = row.getObject("id", UUID::class.java),
                    awardId = UUID.fromString(row.getString("target_id")),
                    reasonCode = row.getString("reason"),
                    evidenceId = row.getObject("evidence_id", UUID::class.java),
                    actorId = row.getObject("actor_id", UUID::class.java),
                    correlationId = row.getObject("correlation_id", UUID::class.java),
                )
            }.list()

    private fun <T> assertExactlyOnePerId(
        label: String,
        ids: List<T>,
    ) {
        val counts = ids.groupingBy { it }.eachCount()
        assertThat(counts.values)
            .describedAs("$label must appear exactly once per ID, counts=$counts")
            .allSatisfy { count -> assertThat(count).isEqualTo(1) }
    }

    private fun <T> assertZeroBidirectionalDiff(
        leftName: String,
        left: Set<T>,
        rightName: String,
        right: Set<T>,
    ) {
        assertThat(left - right)
            .describedAs("Only in $leftName (missing from $rightName)")
            .isEmpty()
        assertThat(right - left)
            .describedAs("Only in $rightName (missing from $leftName)")
            .isEmpty()
    }
}

class BadgeRevocationReconciliationTest {
    private val json = ObjectMapper()

    @Test
    fun `fails when one missing award and one duplicate outbox event have the same total count`() {
        val badge = newId()
        val cause = newId()
        val first = revokedAward(badge, cause)
        val second = revokedAward(badge, cause)
        val duplicateOutbox = outboxEntry(first, published = false).copy(rowId = newId(), eventId = newId())
        val snapshot =
            BadgeRevocationSnapshot(
                awards = listOf(first, second),
                outbox = listOf(outboxEntry(first, published = true), duplicateOutbox),
                audits = listOf(auditEntry(first), auditEntry(second)),
            )

        assertThat(snapshot.outbox).hasSize(2)
        assertThrows<AssertionError> {
            BadgeRevocationReconciliation.verify(snapshot, setOf(first.awardId, second.awardId))
        }
    }

    @Test
    fun `fails when one missing audit record and one duplicate audit record have the same total count`() {
        val badge = newId()
        val cause = newId()
        val first = revokedAward(badge, cause)
        val second = revokedAward(badge, cause)
        val duplicateAudit = auditEntry(first).copy(auditId = newId())
        val snapshot =
            BadgeRevocationSnapshot(
                awards = listOf(first, second),
                outbox = listOf(outboxEntry(first, published = true), outboxEntry(second, published = false)),
                audits = listOf(auditEntry(first), duplicateAudit),
            )

        assertThat(snapshot.audits).hasSize(2)
        assertThrows<AssertionError> {
            BadgeRevocationReconciliation.verify(snapshot, setOf(first.awardId, second.awardId))
        }
    }

    @Test
    fun `fails when revocation or event identifier mismatches for the same awardId`() {
        val badge = newId()
        val cause = newId()
        val award = revokedAward(badge, cause)
        val wrongRevocation =
            BadgeRevocationSnapshot(
                awards = listOf(award),
                outbox = listOf(outboxEntry(award, published = false).copy(revocationId = newId())),
                audits = listOf(auditEntry(award)),
            )
        val wrongAuditEvent =
            BadgeRevocationSnapshot(
                awards = listOf(award),
                outbox = listOf(outboxEntry(award, published = false)),
                audits = listOf(auditEntry(award).copy(auditId = newId())),
            )

        assertThrows<AssertionError> { BadgeRevocationReconciliation.verify(wrongRevocation, setOf(award.awardId)) }
        assertThrows<AssertionError> { BadgeRevocationReconciliation.verify(wrongAuditEvent, setOf(award.awardId)) }
    }

    @Test
    fun `fails when one missing award and one unexpected award have the same total count`() {
        val badge = newId()
        val cause = newId()
        val first = revokedAward(badge, cause)
        val second = revokedAward(badge, cause)
        val extra = revokedAward(badge, cause)
        val snapshot =
            BadgeRevocationSnapshot(
                awards = listOf(first, second),
                outbox = listOf(outboxEntry(first, published = true), outboxEntry(extra, published = false)),
                audits = listOf(auditEntry(first), auditEntry(second)),
            )

        assertThat(snapshot.outbox).hasSize(2)
        assertThrows<AssertionError> {
            BadgeRevocationReconciliation.verify(snapshot, setOf(first.awardId, second.awardId))
        }
    }

    @Test
    fun `reconciles published and unpublished outbox events together`() {
        val badge = newId()
        val cause = newId()
        val first = revokedAward(badge, cause)
        val second = revokedAward(badge, cause)
        val snapshot =
            BadgeRevocationSnapshot(
                awards = listOf(first, second),
                outbox = listOf(outboxEntry(first, published = true), outboxEntry(second, published = false)),
                audits = listOf(auditEntry(first), auditEntry(second)),
            )

        val verified = BadgeRevocationReconciliation.verify(snapshot, setOf(first.awardId, second.awardId))
        assertThat(verified.publishedOutboxCount).isEqualTo(1)
        assertThat(verified.unpublishedOutboxCount).isEqualTo(1)
    }

    private fun revokedAward(
        badgeId: UUID,
        causationId: UUID,
    ) = RevokedAwardEntry(
        awardId = newId(),
        badgeId = badgeId,
        revocationId = newId(),
        eventId = newId(),
        reasonCode = "DEFINITION_DEACTIVATED",
        causationId = causationId,
    )

    private fun outboxEntry(
        award: RevokedAwardEntry,
        published: Boolean,
    ) = RevokedOutboxEntry(
        rowId = award.eventId,
        eventId = award.eventId,
        topic = "badge.award.events",
        partitionKey = award.awardId.toString(),
        awardId = award.awardId,
        badgeId = award.badgeId,
        revocationId = award.revocationId,
        reasonCode = award.reasonCode,
        causationId = award.causationId,
        published = published,
        payload = json.createObjectNode(),
    )

    private fun auditEntry(award: RevokedAwardEntry) =
        RevokedAuditEntry(
            auditId = award.eventId,
            awardId = award.awardId,
            reasonCode = award.reasonCode,
            evidenceId = newId(),
            actorId = newId(),
            correlationId = award.causationId ?: award.eventId,
        )
}
