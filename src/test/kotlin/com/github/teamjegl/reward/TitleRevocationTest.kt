package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.github.teamjegl.reward.adapter.JdbcTitleCatalog
import com.github.teamjegl.reward.adapter.kafka.RewardOutboxRelay
import com.github.teamjegl.reward.application.AdminAuditStore
import com.github.teamjegl.reward.application.DeactivateTitle
import com.github.teamjegl.reward.application.DefinitionExposureEvents
import com.github.teamjegl.reward.application.GrantTitle
import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.application.RevokeTitle
import com.github.teamjegl.reward.application.TitleAwardNotFound
import com.github.teamjegl.reward.application.TitleAwardStore
import com.github.teamjegl.reward.application.TitleGrantUnavailable
import com.github.teamjegl.reward.application.TitleNotFound
import com.github.teamjegl.reward.application.TitleRevocationFlag
import com.github.teamjegl.reward.application.TitleRevocationMismatch
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.TitleRevocationReason
import com.github.teamjegl.reward.domain.TitleRevocationReason.DEFINITION_DEACTIVATED
import com.github.teamjegl.reward.domain.TitleRevocationReason.OPERATOR_REVOKED
import com.github.teamjegl.reward.domain.TitleRevocationReason.POLICY_VIOLATION
import com.github.teamjegl.reward.domain.TitleRevocationRequest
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

@Suppress("LongParameterList")
@SpringBootTest(
    properties = [
        "spring.flyway.schemas=title_revoke_test",
        "spring.datasource.hikari.schema=title_revoke_test",
        "reward.title.revocation.enabled=true",
    ],
)
class TitleRevocationTest
    @Autowired
    constructor(
        private val grantTitle: GrantTitle,
        private val revokeTitle: RevokeTitle,
        private val store: TitleAwardStore,
        private val exposures: DefinitionExposureEvents,
        private val audit: AdminAuditStore,
        private val catalog: JdbcTitleCatalog,
        private val db: JdbcClient,
        private val transactionManager: PlatformTransactionManager,
    ) {
        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }

        private val admin = newId()
        private val flag = TitleRevocationFlag("true")

        @BeforeEach
        fun clear() {
            db.sql("TRUNCATE title_award, title_definition, outbox_event, admin_audit_record").update()
        }

        @Test
        fun `operator revocation publishes one revoked event keyed by the award after its grant`() {
            val award = grantTitle.grant(grant(title()))
            val evidence = newId()
            val request = TitleRevocationRequest(newId(), award.id, OPERATOR_REVOKED, evidence)
            val actor = actor()
            val revoked = revokeTitle.revoke(request, actor)

            val records = relayAll()
            assertThat(records.map { it.key() }).containsExactly(award.id.toString(), award.id.toString())
            RewardEventContract.verify(records[0], "title.award.granted.v1", "title-award", null, null)
            val event = RewardEventContract.verify(records[1], "title.award.revoked.v1", "title-award", null, null)
            assertRevokedEvent(event, revoked, OPERATOR_REVOKED)
            val revocation = revoked.revocation!!
            assertThat(event.path("id").asText()).isEqualTo(revocation.eventId.toString())
            // Neither the evidence ID nor the administrator leaves the service.
            assertThat(records[1].value()).doesNotContain(evidence.toString()).doesNotContain(admin.toString())

            val record = audit.find("TITLE_AWARD_REVOKED", "title-award", award.id.toString())!!
            assertThat(record.evidenceId).isEqualTo(evidence)
            assertThat(record.actorType).isEqualTo("USER")
            assertThat(record.actorId).isEqualTo(admin)
            assertThat(record.targetNamespace).isEqualTo("reward")
            assertThat(record.reason).isEqualTo("OPERATOR_REVOKED")
            assertThat(record.beforeState).isEqualTo("AWARD_ACTIVE")
            assertThat(record.afterState).isEqualTo("AWARD_REVOKED")
            assertThat(record.requestId).isEqualTo(actor.requestId)
            assertThat(record.correlationId).isEqualTo(revocation.eventId)
            assertThat(record.time).isEqualTo(revocation.revokedAt)
        }

        @Test
        fun `repeated revocation returns the stored result without another event`() {
            val award = grantTitle.grant(grant(title()))
            val request = TitleRevocationRequest(newId(), award.id, POLICY_VIOLATION, newId())
            val revoked = revoke(request)

            assertThat(revoke(request)).isEqualTo(revoked)
            assertThat(revoke(TitleRevocationRequest(newId(), award.id, OPERATOR_REVOKED, newId())))
                .isEqualTo(revoked)
            assertThrows<TitleRevocationMismatch> { revoke(request.copy(reason = OPERATOR_REVOKED)) }
            assertThrows<TitleRevocationMismatch> {
                revoke(request.copy(evidenceId = newId()))
            }
            val other = grantTitle.grant(grant(title()))
            assertThrows<TitleRevocationMismatch> { revoke(request.copy(awardId = other.id)) }
            assertThat(store.findById(other.id)!!.revocation).isNull()
            val missing = TitleRevocationRequest(newId(), newId(), OPERATOR_REVOKED, newId())
            assertThrows<TitleAwardNotFound> { revoke(missing) }
            assertThat(revokedEvents()).hasSize(1)
            assertThat(auditCount()).isEqualTo(1)
        }

        @Test
        fun `concurrent revocations of one award write one event`() {
            val award = grantTitle.grant(grant(title()))
            val requests = List(4) { TitleRevocationRequest(newId(), award.id, OPERATOR_REVOKED, newId()) }
            val results =
                Executors.newFixedThreadPool(requests.size).use { executor ->
                    val ready = CountDownLatch(requests.size)
                    requests
                        .map { request ->
                            executor.submit<TitleAward> {
                                ready.countDown()
                                check(ready.await(5, TimeUnit.SECONDS))
                                revoke(request)
                            }
                        }.map { it.get(10, TimeUnit.SECONDS) }
                }
            assertThat(results.distinct()).hasSize(1)
            assertThat(revokedEvents()).hasSize(1)
        }

        @Test
        fun `outbox failure rolls back the revocation and permits retry`() {
            val award = grantTitle.grant(grant(title()))
            val request = TitleRevocationRequest(newId(), award.id, OPERATOR_REVOKED, newId())
            val rejectRevoked = "ADD CONSTRAINT reject_revoked CHECK (payload NOT LIKE '%award.revoked%')"
            db.sql("ALTER TABLE outbox_event $rejectRevoked").update()
            try {
                assertThrows<DataIntegrityViolationException> { revoke(request) }
            } finally {
                db.sql("ALTER TABLE outbox_event DROP CONSTRAINT reject_revoked").update()
            }
            assertThat(store.findById(award.id)!!.revocation).isNull()
            assertThat(revokedEvents()).isEmpty()
            assertThat(auditCount()).isZero()

            val revoked = revoke(request)
            assertThat(revoked.revocation!!.revocationId).isEqualTo(request.revocationId)
            assertThat(revokedEvents()).hasSize(1)
        }

        @Test
        fun `revoked title can be granted again under a new award ID`() {
            val title = title()
            val first = grant(title)
            val award = grantTitle.grant(first)
            assertThrows<TitleGrantUnavailable> { grantTitle.grant(first.copy(idempotencyKey = UUID.randomUUID())) }
            val revoked = revoke(TitleRevocationRequest(newId(), award.id, OPERATOR_REVOKED, newId()))

            val again = grantTitle.grant(first.copy(idempotencyKey = UUID.randomUUID()))
            assertThat(again.id).isNotEqualTo(award.id)
            assertThat(again.revocation).isNull()
            assertThat(grantTitle.grant(first)).isEqualTo(revoked)

            val owned = catalog.owned(first.userId, null, 10)
            assertThat(owned.map { it["awardId"] to it["revokedAt"] })
                .containsExactly(award.id to revoked.revocation!!.revokedAt, again.id to null)
            // A cursor at the revoked award is valid for the owner.
            assertThat(catalog.owned(first.userId, award.id, 10).map { it["awardId"] }).containsExactly(again.id)

            val records = relayAll()
            assertThat(records.map { it.key() })
                .containsExactly(award.id.toString(), award.id.toString(), again.id.toString())
            val regrant = RewardEventContract.verify(records[2], "title.award.granted.v1", "title-award", null, null)
            assertThat(regrant.at("/data/version").asInt()).isEqualTo(1)
        }

        @Test
        fun `definition deactivation revokes each active award once in batches with causation`() {
            val title = title()
            val otherTitle = title()
            val awards = List(5) { grantTitle.grant(grant(title)) }
            val earlier = revoke(TitleRevocationRequest(newId(), awards[0].id, OPERATOR_REVOKED, newId()))
            val untouched = grantTitle.grant(grant(otherTitle))
            db.sql("DELETE FROM outbox_event").update()
            val deactivation = DeactivateTitle(store, revokeTitle, exposures, flag, transactionManager, 2)
            val cause = newId()
            val evidence = newId()
            val actor = actor()

            assertThat(deactivation.deactivate(title, cause, evidence, actor)).isEqualTo(4)

            val status = db.sql("SELECT status FROM title_definition WHERE id = ?").param(title)
            assertThat(status.query(String::class.java).single()).isEqualTo("INACTIVE")
            val records = relayAll()
            assertThat(records.map { it.key() })
                .containsExactlyInAnyOrderElementsOf(awards.drop(1).map { it.id.toString() })
            records.forEach { record ->
                val event =
                    RewardEventContract.verify(record, "title.award.revoked.v1", "title-award", cause.toString(), null)
                val award = store.findById(UUID.fromString(record.key()))!!
                assertRevokedEvent(event, award, DEFINITION_DEACTIVATED)
                val audited = audit.find("TITLE_AWARD_REVOKED", "title-award", record.key())!!
                assertThat(audited.evidenceId).isEqualTo(evidence)
                assertThat(audited.actorId).isEqualTo(admin)
                assertThat(audited.requestId).isEqualTo(actor.requestId)
                assertThat(audited.correlationId).isEqualTo(cause)
            }
            assertThat(records.map { it.value() }.distinct()).hasSize(4)
            assertThat(store.findById(earlier.id)).isEqualTo(earlier)
            assertThat(store.findById(untouched.id)!!.revocation).isNull()

            assertThat(deactivation.deactivate(title, cause, evidence, actor)).isZero()
            assertThat(revokedEvents()).hasSize(4)
            assertThat(auditCount()).isEqualTo(5)
            assertThrows<TitleGrantUnavailable> { grantTitle.grant(grant(title)) }
            assertThrows<TitleNotFound> { deactivation.deactivate(newId(), cause, evidence, actor) }
            assertThrows<IllegalArgumentException> {
                DeactivateTitle(store, revokeTitle, exposures, flag, transactionManager, 0)
            }
        }

        @Test
        fun `deactivation revocation requires a causation ID`() {
            assertThrows<IllegalArgumentException> {
                TitleRevocationRequest(newId(), newId(), DEFINITION_DEACTIVATED, newId())
            }
            assertThrows<IllegalArgumentException> {
                TitleRevocationRequest(UUID.randomUUID(), newId(), OPERATOR_REVOKED, newId())
            }
            assertThrows<IllegalArgumentException> {
                TitleRevocationRequest(newId(), newId(), OPERATOR_REVOKED, UUID.randomUUID())
            }
        }

        private fun assertRevokedEvent(
            event: JsonNode,
            award: TitleAward,
            reason: TitleRevocationReason,
        ) {
            val revocation = award.revocation!!
            assertThat(event.path("source").asText()).isEqualTo("/reward-service")
            assertThat(event.path("time").asText()).isEqualTo(revocation.revokedAt.toString())
            assertThat(event.at("/data/version").asInt()).isEqualTo(2)
            assertThat(event.at("/data/awardId").asText()).isEqualTo(award.id.toString())
            assertThat(event.at("/data/titleId").asText()).isEqualTo(award.grant.titleId.toString())
            assertThat(event.at("/data/userId").asText()).isEqualTo(award.grant.userId.toString())
            assertThat(event.at("/data/revocationId").asText()).isEqualTo(revocation.revocationId.toString())
            assertThat(event.at("/data/reasonCode").asText()).isEqualTo(reason.name)
            assertThat(event.at("/data/revokedAt").asText()).isEqualTo(revocation.revokedAt.toString())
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

        private fun revokedEvents(): List<String?> =
            db
                .sql("SELECT payload FROM outbox_event WHERE payload LIKE '%title.award.revoked.v1%'")
                .query(String::class.java)
                .list()

        private fun auditCount(): Int =
            db
                .sql("SELECT count(*) FROM admin_audit_record")
                .query(Int::class.java)
                .single()

        private fun actor() = RevocationActor(admin, newId())

        private fun revoke(request: TitleRevocationRequest): TitleAward = revokeTitle.revoke(request, actor())

        private fun title(): UUID {
            val id = newId()
            db
                .sql(
                    """
                    INSERT INTO title_definition (id, names, text_style_key, status)
                    VALUES (?, '{"en":"Explorer"}', 'ink', 'ACTIVE')
                    """.trimIndent(),
                ).param(id)
                .update()
            return id
        }

        private fun grant(titleId: UUID) = TitleGrant(UUID.randomUUID(), newId(), titleId)
    }
