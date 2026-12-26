package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.application.AdminAuditStore
import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.BadgeNotFound
import com.github.teamjegl.reward.application.BadgeRevocationFlag
import com.github.teamjegl.reward.application.DeactivateBadge
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.application.RevokeBadge
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeRevocationReason.DEFINITION_DEACTIVATED
import com.github.teamjegl.reward.domain.BadgeRevocationReason.OPERATOR_REVOKED
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Deactivating a badge definition blocks further grants and revokes every active award once. */
@SpringBootTest(
    properties = [
        "spring.flyway.schemas=badge_deactivate_test",
        "spring.datasource.hikari.schema=badge_deactivate_test",
        "reward.badge.revocation.enabled=true",
    ],
)
class BadgeDeactivationTest
    @Autowired
    constructor(
        private val grantSystemBadge: GrantSystemBadge,
        private val grantBadge: GrantBadge,
        private val revokeBadge: RevokeBadge,
        private val store: BadgeAwardStore,
        private val audit: AdminAuditStore,
        private val db: JdbcClient,
        private val transactionManager: PlatformTransactionManager,
    ) {
        private val json = ObjectMapper()
        private val actor = RevocationActor(newId(), newId())
        private val cause = newId()
        private val evidence = newId()

        @BeforeEach
        fun clear() {
            db.sql("TRUNCATE badge_award, badge_definition, outbox_event, admin_audit_record").update()
        }

        @Test
        fun `each active award is revoked once in batches with causation, evidence and audit`() {
            val badge = newId()
            val awards = List(5) { grant(badge) }
            val request = BadgeRevocationRequest(newId(), awards[0].grant.awardId, OPERATOR_REVOKED, newId())
            val earlier = revokeBadge.revoke(request, actor)
            val untouched = grant(newId())
            db.sql("DELETE FROM outbox_event").update()

            assertThat(deactivation(2).deactivate(badge, cause, evidence, actor)).isEqualTo(4)

            val events = revokedEvents()
            assertThat(events.map { it.at("/data/awardId").asText() })
                .containsExactlyInAnyOrderElementsOf(awards.drop(1).map { it.grant.awardId.toString() })
            events.forEach { event ->
                assertThat(RewardEventContract.validate("badge.award.revoked.v1", event)).isEmpty()
                assertThat(event.path("causationid").asText()).isEqualTo(cause.toString())
                assertThat(event.at("/data/reasonCode").asText()).isEqualTo("DEFINITION_DEACTIVATED")
                assertThat(event.toString()).doesNotContain(evidence.toString(), actor.userId.toString())
                val record = audit.find("BADGE_AWARD_REVOKED", "badge-award", event.at("/data/awardId").asText())!!
                assertThat(record.id.toString()).isEqualTo(event.path("id").asText())
                assertThat(record.reason).isEqualTo("DEFINITION_DEACTIVATED")
                assertThat(record.evidenceId).isEqualTo(evidence)
                assertThat(record.actorId).isEqualTo(actor.userId)
                assertThat(record.correlationId).isEqualTo(cause)
            }
            assertThat(events.map { it.path("id").asText() }.distinct()).hasSize(4)
            assertThat(store.find(earlier.grant.awardId)).isEqualTo(earlier)
            assertThat(store.find(untouched.grant.awardId)!!.revocation).isNull()

            assertThat(deactivation(2).deactivate(badge, cause, evidence, actor)).isZero()
            assertThat(revokedEvents()).hasSize(4)
        }

        @Test
        fun `a deactivated badge is skipped by every grant path while other inactive badges are still granted`() {
            val badge = newId()
            val first = grant(badge)
            deactivation().deactivate(badge, cause, evidence, actor)

            assertThat(grantSystemBadge.grant(systemGrant(badge, first.grant.userId))).isNull()
            assertThat(grantSystemBadge.grant(systemGrant(badge))).isNull()
            val automatic =
                BadgeGrant(
                    newId(),
                    badge,
                    newId(),
                    null,
                    BadgeVisibility.PUBLIC,
                    BadgeSourceType.CHALLENGE_COMPLETION,
                    newId(),
                )
            assertThat(grantBadge.grant(automatic, newId())).isNull()
            assertThat(count("SELECT count(*) FROM badge_award")).isEqualTo(1)
            // A definition registered by its first grant is INACTIVE by default and stays grantable.
            assertThat(grant(newId()).revocation).isNull()
        }

        @Test
        fun `a grant in flight commits before the deactivation and is revoked by it`() {
            val badge = newId()
            grant(badge)
            Executors.newSingleThreadExecutor().use { executor ->
                val (inFlight, deactivated) =
                    checkNotNull(
                        TransactionTemplate(transactionManager).execute {
                            val award = grant(badge)
                            val result =
                                executor.submit<Int> { deactivation().deactivate(badge, cause, evidence, actor) }
                            awaitBlocked("deactivated_at = COALESCE")
                            award to result
                        },
                    )
                assertThat(deactivated.get(10, TimeUnit.SECONDS)).isEqualTo(2)
                val revocation = store.find(inFlight.grant.awardId)!!.revocation!!
                assertThat(revocation.reason).isEqualTo(DEFINITION_DEACTIVATED)
            }
        }

        @Test
        fun `a grant that waits for a deactivation in flight is skipped`() {
            val badge = newId()
            grant(badge)
            Executors.newSingleThreadExecutor().use { executor ->
                val waiting =
                    checkNotNull(
                        TransactionTemplate(transactionManager).execute {
                            assertThat(store.deactivate(badge)).isTrue()
                            val result = executor.submit<BadgeAward?> { grantSystemBadge.grant(systemGrant(badge)) }
                            // Either the implicit definition registration or the award insert waits.
                            awaitBlocked("INSERT INTO badge_")
                            result
                        },
                    )
                assertThat(waiting.get(10, TimeUnit.SECONDS)).isNull()
            }
            assertThat(count("SELECT count(*) FROM badge_award")).isEqualTo(1)
        }

        @Test
        fun `a failed batch keeps earlier batches and a retry resumes`() {
            val badge = newId()
            val awards = List(3) { grant(badge) }.sortedBy { it.grant.awardId.toString() }
            val last = awards.last().grant.awardId
            val reject = "ADD CONSTRAINT reject_last CHECK (payload NOT LIKE '%award.revoked%$last%')"
            db.sql("ALTER TABLE outbox_event $reject").update()
            try {
                assertThrows<DataIntegrityViolationException> {
                    deactivation(1).deactivate(badge, cause, evidence, actor)
                }
            } finally {
                db.sql("ALTER TABLE outbox_event DROP CONSTRAINT reject_last").update()
            }
            assertThat(count("SELECT count(*) FROM badge_award WHERE revoked_at IS NOT NULL")).isEqualTo(2)
            assertThat(count("SELECT count(*) FROM admin_audit_record")).isEqualTo(2)
            assertThat(grantSystemBadge.grant(systemGrant(badge))).isNull()

            assertThat(deactivation(1).deactivate(badge, cause, evidence, actor)).isEqualTo(1)
            assertThat(revokedEvents()).hasSize(3)
        }

        @Test
        fun `deactivation rejects an unknown badge, an invalid ID and a batch size below one`() {
            assertThrows<BadgeNotFound> { deactivation().deactivate(newId(), cause, evidence, actor) }
            val badge = grant(newId()).grant.badgeId
            assertThrows<IllegalArgumentException> {
                deactivation().deactivate(badge, cause, UUID.randomUUID(), actor)
            }
            assertThrows<IllegalArgumentException> {
                deactivation().deactivate(badge, UUID.randomUUID(), evidence, actor)
            }
            assertThat(count("SELECT count(*) FROM badge_definition WHERE deactivated_at IS NOT NULL")).isZero()
            assertThrows<IllegalArgumentException> { deactivation(0) }
            // The marker cannot stay on a definition that is activated again.
            deactivation().deactivate(badge, cause, evidence, actor)
            assertThrows<DataIntegrityViolationException> {
                db.sql("UPDATE badge_definition SET status = 'ACTIVE' WHERE id = ?").param(badge).update()
            }
        }

        private fun deactivation(batchSize: Int = 500) =
            DeactivateBadge(store, revokeBadge, BadgeRevocationFlag("true"), transactionManager, batchSize)

        /**
         * Waits until another session's [statement] is blocked by the caller's open transaction. Each poll uses its
         * own transaction, because PostgreSQL keeps the first pg_stat_activity snapshot for the rest of a transaction.
         */
        private fun awaitBlocked(statement: String) {
            val waiting =
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' " +
                    "AND query LIKE '%$statement%' AND pid <> pg_backend_pid()"
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
            val poll = TransactionTemplate(transactionManager)
            poll.propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
            while (poll.execute { count(waiting) } == 0) {
                check(System.nanoTime() < deadline) { "No session waits on: $statement" }
                Thread.sleep(20)
            }
        }

        private fun count(sql: String): Int = db.sql(sql).query(Int::class.java).single()

        private fun revokedEvents(): List<JsonNode> =
            db
                .sql("SELECT payload FROM outbox_event WHERE payload LIKE '%badge.award.revoked.v1%'")
                .query(String::class.java)
                .list()
                .map(json::readTree)

        private fun systemGrant(
            badge: UUID,
            user: UUID = newId(),
        ) = SystemBadgeGrant(newId(), badge, user, null, BadgeVisibility.PUBLIC, newId())

        private fun grant(badge: UUID): BadgeAward = checkNotNull(grantSystemBadge.grant(systemGrant(badge)))

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
