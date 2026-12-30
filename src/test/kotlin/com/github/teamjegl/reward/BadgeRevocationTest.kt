package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.github.teamjegl.reward.adapter.JdbcBadgeCatalog
import com.github.teamjegl.reward.adapter.kafka.RewardOutboxRelay
import com.github.teamjegl.reward.application.AdminAuditStore
import com.github.teamjegl.reward.application.BadgeAwardNotFound
import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.BadgeRevocationMismatch
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.application.RevokeBadge
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeRevocationReason
import com.github.teamjegl.reward.domain.BadgeRevocationReason.DEFINITION_DEACTIVATED
import com.github.teamjegl.reward.domain.BadgeRevocationReason.OPERATOR_REVOKED
import com.github.teamjegl.reward.domain.BadgeRevocationReason.POLICY_VIOLATION
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doReturn
import org.mockito.Mockito.mock
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(
    properties = [
        "spring.flyway.schemas=badge_revoke_test",
        "spring.datasource.hikari.schema=badge_revoke_test",
        "reward.badge.revocation.enabled=true",
    ],
)
class BadgeRevocationTest
    @Autowired
    constructor(
        private val grantBadge: GrantSystemBadge,
        private val revokeBadge: RevokeBadge,
        private val store: BadgeAwardStore,
        private val audit: AdminAuditStore,
        private val catalog: JdbcBadgeCatalog,
        private val db: JdbcClient,
        private val transactionManager: PlatformTransactionManager,
    ) {
        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }

        private val admin = newId()

        @BeforeEach
        fun clear() {
            db.sql("TRUNCATE badge_award, badge_definition, outbox_event, admin_audit_record").update()
        }

        @Test
        fun `administrator revocation publishes one schema-valid revoked event keyed by the award after its grant`() {
            val award = grant(badge())
            val evidence = newId()
            val request = BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, evidence)
            val actor = actor()
            val revoked = revokeBadge.revoke(request, actor)

            val records = relayAll()
            val key = award.grant.awardId.toString()
            assertThat(records.map { it.key() }).containsExactly(key, key)
            assertThat(records.map { it.topic() }).containsOnly("badge.award.events")
            RewardEventContract.verify(records[0], "badge.award.granted.v1", "award", null, null)
            val event = RewardEventContract.verify(records[1], "badge.award.revoked.v1", "award", null, null)
            assertRevokedEvent(event, revoked, OPERATOR_REVOKED)
            assertThat(event.path("id").asText()).isEqualTo(revoked.revocation!!.eventId.toString())
            // Neither the evidence ID nor the administrator leaves the service.
            assertThat(records[1].value()).doesNotContain(evidence.toString()).doesNotContain(admin.toString())

            val record = audit.find("BADGE_AWARD_REVOKED", "badge-award", key)!!
            assertThat(record.evidenceId).isEqualTo(evidence)
            assertThat(record.actorType).isEqualTo("USER")
            assertThat(record.actorId).isEqualTo(admin)
            assertThat(record.targetNamespace).isEqualTo("reward")
            assertThat(record.reason).isEqualTo("OPERATOR_REVOKED")
            assertThat(record.beforeState).isEqualTo("AWARD_ACTIVE")
            assertThat(record.afterState).isEqualTo("AWARD_REVOKED")
            assertThat(record.requestId).isEqualTo(actor.requestId)
            assertThat(record.correlationId).isEqualTo(revoked.revocation.eventId)
            assertThat(record.time).isEqualTo(revoked.revocation.revokedAt)
            val evidenceColumns =
                db
                    .sql(
                        """
                        SELECT count(*) FROM information_schema.columns
                        WHERE table_schema = 'badge_revoke_test' AND table_name = 'badge_award'
                            AND column_name LIKE '%evidence%'
                        """.trimIndent(),
                    ).query(Int::class.java)
                    .single()
            assertThat(evidenceColumns).isZero()
        }

        @Test
        fun `revoking an already revoked award returns the stored result without another event`() {
            val award = grant(badge())
            val request = BadgeRevocationRequest(newId(), award.grant.awardId, POLICY_VIOLATION, newId())
            val revoked = revokeBadge.revoke(request, actor())

            assertThat(revokeBadge.revoke(request, actor())).isEqualTo(revoked)
            val another = BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, newId())
            assertThat(revokeBadge.revoke(another, actor())).isEqualTo(revoked)
            assertThrows<BadgeRevocationMismatch> {
                revokeBadge.revoke(request.copy(reason = OPERATOR_REVOKED), actor())
            }
            assertThrows<BadgeRevocationMismatch> { revokeBadge.revoke(request.copy(evidenceId = newId()), actor()) }
            val other = grant(badge())
            assertThrows<BadgeRevocationMismatch> {
                revokeBadge.revoke(request.copy(awardId = other.grant.awardId), actor())
            }
            assertThat(store.find(other.grant.awardId)!!.revocation).isNull()
            assertThrows<BadgeAwardNotFound> {
                revokeBadge.revoke(BadgeRevocationRequest(newId(), newId(), OPERATOR_REVOKED, newId()), actor())
            }
            val verified =
                BadgeRevocationReconciliation.verify(
                    db,
                    mapOf(award.grant.awardId to ExpectedRevocationAudit(request.evidenceId, admin)),
                )
            assertThat(verified.identityByAwardId()[award.grant.awardId])
                .isEqualTo(revoked.revocation!!.revocationId to revoked.revocation.eventId)
        }

        @Test
        fun `concurrent revocations of one award write one event and one audit record`() {
            val award = grant(badge())
            val requests =
                List(4) { BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, newId()) }
            val results =
                Executors.newFixedThreadPool(requests.size).use { executor ->
                    val ready = CountDownLatch(requests.size)
                    requests
                        .map { request ->
                            executor.submit<BadgeAward> {
                                ready.countDown()
                                check(ready.await(5, TimeUnit.SECONDS))
                                revokeBadge.revoke(request, actor())
                            }
                        }.map { it.get(10, TimeUnit.SECONDS) }
                }
            assertThat(results.distinct()).hasSize(1)
            val winning = results.first().revocation!!
            val winningRequest = requests.single { it.revocationId == winning.revocationId }
            val verified =
                BadgeRevocationReconciliation.verify(
                    db,
                    mapOf(award.grant.awardId to ExpectedRevocationAudit(winningRequest.evidenceId, admin)),
                )
            assertThat(verified.identityByAwardId()[award.grant.awardId])
                .isEqualTo(winning.revocationId to winning.eventId)
        }

        @Test
        fun `outbox failure rolls back the revocation and its audit record and permits retry`() {
            val earlier = grant(badge())
            val earlierRequest = BadgeRevocationRequest(newId(), earlier.grant.awardId, OPERATOR_REVOKED, newId())
            val earlierRevoked = revokeBadge.revoke(earlierRequest, actor())
            relayAll()

            val award = grant(badge())
            val request = BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, newId())
            val target = award.grant.awardId
            val rejectRevoked = "ADD CONSTRAINT reject_revoked CHECK (payload NOT LIKE '%award.revoked%$target%')"
            db.sql("ALTER TABLE outbox_event $rejectRevoked").update()
            try {
                assertThrows<DataIntegrityViolationException> { revokeBadge.revoke(request, actor()) }
            } finally {
                db.sql("ALTER TABLE outbox_event DROP CONSTRAINT reject_revoked").update()
            }

            // Immediately after interruption: only the earlier published revocation exists; failed award stays active.
            val earlierExpected =
                mapOf(earlier.grant.awardId to ExpectedRevocationAudit(earlierRequest.evidenceId, admin))
            val afterInterruption = BadgeRevocationReconciliation.verify(db, earlierExpected)
            assertThat(afterInterruption.publishedOutboxCount).isEqualTo(1)
            assertThat(afterInterruption.unpublishedOutboxCount).isZero()
            assertThat(store.find(award.grant.awardId)!!.revocation).isNull()

            // After retry: both published and unpublished revocation events reconcile 1:1 without changing earlier IDs.
            val revoked = revokeBadge.revoke(request, actor())
            assertThat(revoked.revocation!!.revocationId).isEqualTo(request.revocationId)
            val expectedBoth =
                earlierExpected + (award.grant.awardId to ExpectedRevocationAudit(request.evidenceId, admin))
            val afterRetry = BadgeRevocationReconciliation.verify(db, expectedBoth)
            assertThat(afterRetry.publishedOutboxCount).isEqualTo(1)
            assertThat(afterRetry.unpublishedOutboxCount).isEqualTo(1)
            assertThat(afterRetry.identityByAwardId()[earlier.grant.awardId])
                .isEqualTo(earlierRevoked.revocation!!.revocationId to earlierRevoked.revocation.eventId)
            assertThat(afterRetry.identityByAwardId()[award.grant.awardId])
                .isEqualTo(revoked.revocation.revocationId to revoked.revocation.eventId)

            // After completion re-invocation (same and new revocation IDs, before and after relay): no duplicates.
            assertThat(revokeBadge.revoke(request, actor())).isEqualTo(revoked)
            val secondRequest = BadgeRevocationRequest(newId(), award.grant.awardId, POLICY_VIOLATION, newId())
            assertThat(revokeBadge.revoke(secondRequest, actor())).isEqualTo(revoked)
            assertThat(BadgeRevocationReconciliation.verify(db, expectedBoth)).isEqualTo(afterRetry)

            relayAll()
            assertThat(revokeBadge.revoke(request, actor())).isEqualTo(revoked)
            val afterFinalReplay = BadgeRevocationReconciliation.verify(db, expectedBoth)
            assertThat(afterFinalReplay.publishedOutboxCount).isEqualTo(2)
            assertThat(afterFinalReplay.unpublishedOutboxCount).isZero()
            assertThat(afterFinalReplay.withoutPublicationState()).isEqualTo(afterRetry.withoutPublicationState())
        }

        @Test
        fun `audit failure rolls back the revocation and its outbox event and permits retry`() {
            val award = grant(badge())
            val request = BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, newId())
            val target = award.grant.awardId
            val reject = "ADD CONSTRAINT reject_audit CHECK (target_id <> '$target')"
            db.sql("ALTER TABLE admin_audit_record $reject").update()
            try {
                assertThrows<DataIntegrityViolationException> { revokeBadge.revoke(request, actor()) }
            } finally {
                db.sql("ALTER TABLE admin_audit_record DROP CONSTRAINT reject_audit").update()
            }

            // Immediately after interruption: award, outbox and audit all rolled back together.
            BadgeRevocationReconciliation.verify(db, emptyMap())
            assertThat(store.find(award.grant.awardId)!!.revocation).isNull()

            // After retry: award, outbox and audit match 1:1 by awardId and revocation identifiers.
            val revoked = revokeBadge.revoke(request, actor())
            val expected = mapOf(award.grant.awardId to ExpectedRevocationAudit(request.evidenceId, admin))
            val afterRetry = BadgeRevocationReconciliation.verify(db, expected)
            assertThat(afterRetry.identityByAwardId()[award.grant.awardId])
                .isEqualTo(revoked.revocation!!.revocationId to revoked.revocation.eventId)

            // After completion re-invocation: stored result returns without duplicate event or audit.
            assertThat(revokeBadge.revoke(request, actor())).isEqualTo(revoked)
            assertThat(BadgeRevocationReconciliation.verify(db, expected)).isEqualTo(afterRetry)
        }

        @Test
        fun `reconciliation rejects an unexpected audit record action or target type in the database`() {
            val award = grant(badge())
            val request = BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, newId())
            revokeBadge.revoke(request, actor())
            val expected = mapOf(award.grant.awardId to ExpectedRevocationAudit(request.evidenceId, admin))
            BadgeRevocationReconciliation.verify(db, expected)

            db
                .sql(
                    """
                    INSERT INTO admin_audit_record (id, actor_type, actor_id, action, target_namespace, target_type,
                        target_id, reason, request_id, correlation_id, recorded_at)
                    VALUES (:id, 'USER', :actor, 'TITLE_AWARD_REVOKED', 'reward', 'title-award', :target,
                        'OPERATOR_REVOKED', :req, :corr, now())
                    """.trimIndent(),
                ).param("id", newId())
                .param("actor", admin)
                .param("target", newId().toString())
                .param("req", newId())
                .param("corr", newId())
                .update()

            assertThrows<AssertionError> { BadgeRevocationReconciliation.verify(db, expected) }
        }

        @Test
        fun `a revoked badge is granted again under a new award ID and stays in the owner's list as revoked`() {
            val badge = badge(maxAwards = 1)
            val user = newId()
            val award = grant(badge, user)
            assertThat(grantBadge.grant(systemGrant(badge, user))).isNull()
            val request = BadgeRevocationRequest(newId(), award.grant.awardId, OPERATOR_REVOKED, newId())
            val revoked = revokeBadge.revoke(request, actor())

            val again = grant(badge, user)
            assertThat(again.grant.awardId).isNotEqualTo(award.grant.awardId)
            assertThat(again.sequence).isEqualTo(2)
            assertThat(again.revocation).isNull()

            assertThat(catalog.owned(user, null, 10).map { it["awardId"] to it["revokedAt"] })
                .containsExactly(
                    award.grant.awardId to revoked.revocation!!.revokedAt,
                    again.grant.awardId to null,
                )
            // A cursor at the revoked award is valid for the owner.
            assertThat(catalog.owned(user, award.grant.awardId, 10).map { it["awardId"] })
                .containsExactly(again.grant.awardId)
        }

        @Test
        fun `revocation requests carry UUIDv7 IDs and a deactivation needs its causation`() {
            assertThrows<IllegalArgumentException> {
                BadgeRevocationRequest(newId(), newId(), DEFINITION_DEACTIVATED, newId())
            }
            assertThrows<IllegalArgumentException> {
                BadgeRevocationRequest(newId(), newId(), OPERATOR_REVOKED, UUID.randomUUID())
            }
            assertThrows<IllegalArgumentException> {
                BadgeRevocationRequest(UUID.randomUUID(), newId(), OPERATOR_REVOKED, newId())
            }
            assertThrows<IllegalArgumentException> { RevocationActor(UUID.randomUUID(), newId()) }
        }

        @Test
        fun `a deactivation revocation carries its causation ID`() {
            val award = grant(badge())
            val cause = newId()
            val revoked =
                revokeBadge.revoke(
                    BadgeRevocationRequest(newId(), award.grant.awardId, DEFINITION_DEACTIVATED, newId(), cause),
                    actor(),
                )
            val records = relayAll()
            val event =
                RewardEventContract.verify(records[1], "badge.award.revoked.v1", "award", cause.toString(), null)
            assertRevokedEvent(event, revoked, DEFINITION_DEACTIVATED)
        }

        private fun assertRevokedEvent(
            event: JsonNode,
            award: BadgeAward,
            reason: BadgeRevocationReason,
        ) {
            val revocation = award.revocation!!
            assertThat(event.path("source").asText()).isEqualTo("/badge-service")
            assertThat(event.path("time").asText()).isEqualTo(revocation.revokedAt.toString())
            assertThat(event.at("/data").properties().map { it.key })
                .containsExactlyInAnyOrder(
                    "awardId",
                    "badgeId",
                    "userId",
                    "version",
                    "revocationId",
                    "reasonCode",
                    "revokedAt",
                )
            assertThat(event.at("/data/version").asInt()).isEqualTo(2)
            assertThat(event.at("/data/awardId").asText()).isEqualTo(award.grant.awardId.toString())
            assertThat(event.at("/data/badgeId").asText()).isEqualTo(award.grant.badgeId.toString())
            assertThat(event.at("/data/userId").asText()).isEqualTo(award.grant.userId.toString())
            assertThat(event.at("/data/revocationId").asText()).isEqualTo(revocation.revocationId.toString())
            assertThat(event.at("/data/reasonCode").asText()).isEqualTo(reason.name)
            assertThat(event.at("/data/revokedAt").asText()).isEqualTo(revocation.revokedAt.toString())
            assertThat(RewardEventContract.validate("badge.award.revoked.v1", event)).isEmpty()
        }

        /** Publishes every pending Outbox record through the relay and returns them as consumed records. */
        private fun relayAll(): List<ConsumerRecord<String, String>> {
            val pending =
                db.sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL").query(Int::class.java).single()

            @Suppress("UNCHECKED_CAST")
            val kafka = mock(KafkaTemplate::class.java) as KafkaTemplate<String, String>

            @Suppress("UNCHECKED_CAST")
            val capture =
                ArgumentCaptor.forClass(ProducerRecord::class.java) as ArgumentCaptor<ProducerRecord<String, String>>
            doReturn(CompletableFuture.completedFuture(null)).`when`(kafka).send(any<ProducerRecord<String, String>>())
            val relay = RewardOutboxRelay(db, kafka)
            repeat(pending) { TransactionTemplate(transactionManager).executeWithoutResult { relay.publish() } }
            if (pending == 0) return emptyList()
            verify(kafka, times(pending)).send(capture.capture())
            return capture.allValues.map { produced ->
                ConsumerRecord(produced.topic(), 0, 0, produced.key(), produced.value()).also { consumed ->
                    produced.headers().forEach { consumed.headers().add(it) }
                }
            }
        }

        private fun actor() = RevocationActor(admin, newId())

        private fun badge(maxAwards: Int? = null): UUID {
            val id = newId()
            db
                .sql(
                    """
                    INSERT INTO badge_definition (id, code, status, names, max_award_count)
                    VALUES (:id, :code, 'ACTIVE', '{"en-US":"Fake"}'::jsonb, :max)
                    """.trimIndent(),
                ).param("id", id)
                .param("code", "BRV" + id.toString().takeLast(6).uppercase())
                .param("max", maxAwards, java.sql.Types.INTEGER)
                .update()
            return id
        }

        private fun systemGrant(
            badge: UUID,
            user: UUID,
        ) = SystemBadgeGrant(newId(), badge, user, null, BadgeVisibility.PUBLIC, newId())

        private fun grant(
            badge: UUID,
            user: UUID = newId(),
        ): BadgeAward = checkNotNull(grantBadge.grant(systemGrant(badge, user)))
    }
