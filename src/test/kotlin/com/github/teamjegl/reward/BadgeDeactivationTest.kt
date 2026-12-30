package com.github.teamjegl.reward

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
            val deactivatedIds = awards.drop(1).map { it.grant.awardId }.toSet()
            val expectedAudits =
                mapOf(awards[0].grant.awardId to ExpectedRevocationAudit(request.evidenceId, actor.userId)) +
                    deactivatedIds.associateWith { ExpectedRevocationAudit(evidence, actor.userId) }

            assertThat(deactivation(2).deactivate(badge, cause, evidence, actor)).isEqualTo(4)

            val afterDeactivation = BadgeRevocationReconciliation.verify(db, expectedAudits)
            val events = afterDeactivation.outbox.filter { it.awardId in deactivatedIds }
            assertThat(events.map { it.awardId }).containsExactlyInAnyOrderElementsOf(deactivatedIds)
            events.forEach { entry ->
                val event = entry.payload
                assertThat(RewardEventContract.validate("badge.award.revoked.v1", event)).isEmpty()
                assertThat(event.path("causationid").asText()).isEqualTo(cause.toString())
                assertThat(event.at("/data/reasonCode").asText()).isEqualTo("DEFINITION_DEACTIVATED")
                assertThat(event.toString()).doesNotContain(evidence.toString(), actor.userId.toString())
                val record = audit.find("BADGE_AWARD_REVOKED", "badge-award", entry.awardId.toString())!!
                assertThat(record.id).isEqualTo(entry.eventId)
                assertThat(record.reason).isEqualTo("DEFINITION_DEACTIVATED")
                assertThat(record.evidenceId).isEqualTo(evidence)
                assertThat(record.actorId).isEqualTo(actor.userId)
                assertThat(record.correlationId).isEqualTo(cause)
            }
            assertThat(store.find(earlier.grant.awardId)).isEqualTo(earlier)
            assertThat(store.find(untouched.grant.awardId)!!.revocation).isNull()

            assertThat(deactivation(2).deactivate(badge, cause, evidence, actor)).isZero()
            val afterReplay = BadgeRevocationReconciliation.verify(db, expectedAudits)
            assertThat(afterReplay).isEqualTo(afterDeactivation)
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
            val untouched = grant(newId())
            val committedIds = awards.take(2).map { it.grant.awardId }.toSet()
            val allIds = awards.map { it.grant.awardId }.toSet()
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

            // Immediately after interruption: only committed batches are revoked, and the failed award stays active.
            val afterInterruption = BadgeRevocationReconciliation.verify(db, committedIds, evidence, actor.userId)
            assertThat(afterInterruption.publishedOutboxCount).isZero()
            assertThat(afterInterruption.unpublishedOutboxCount).isEqualTo(2)
            assertThat(BadgeRevocationReconciliation.activeAwardIds(db, badge)).containsExactly(last)
            assertThat(store.find(untouched.grant.awardId)!!.revocation).isNull()
            assertThat(grantSystemBadge.grant(systemGrant(badge))).isNull()

            // Publish earlier outbox events before resume so published and unpublished events coexist on resume.
            BadgeRevocationReconciliation.relayPending(db, transactionManager)
            val afterPublish = BadgeRevocationReconciliation.verify(db, committedIds, evidence, actor.userId)
            assertThat(afterPublish.publishedOutboxCount).isEqualTo(2)
            assertThat(afterPublish.unpublishedOutboxCount).isZero()

            // After resume: remaining award is revoked once and earlier revocation IDs remain intact.
            assertThat(deactivation(1).deactivate(badge, cause, evidence, actor)).isEqualTo(1)
            val afterResume = BadgeRevocationReconciliation.verify(db, allIds, evidence, actor.userId)
            assertThat(afterResume.publishedOutboxCount).isEqualTo(2)
            assertThat(afterResume.unpublishedOutboxCount).isEqualTo(1)
            assertThat(BadgeRevocationReconciliation.activeAwardIds(db, badge)).isEmpty()
            assertThat(store.find(untouched.grant.awardId)!!.revocation).isNull()
            committedIds.forEach { awardId ->
                assertThat(afterResume.identityByAwardId()[awardId])
                    .isEqualTo(afterInterruption.identityByAwardId()[awardId])
            }

            // After completion re-invocation (before and after relaying the last event): zero changes or duplicates.
            assertThat(deactivation(1).deactivate(badge, cause, evidence, actor)).isZero()
            assertThat(BadgeRevocationReconciliation.verify(db, allIds, evidence, actor.userId)).isEqualTo(afterResume)

            BadgeRevocationReconciliation.relayPending(db, transactionManager)
            assertThat(deactivation(1).deactivate(badge, cause, evidence, actor)).isZero()
            val afterFinalReplay = BadgeRevocationReconciliation.verify(db, allIds, evidence, actor.userId)
            assertThat(afterFinalReplay.publishedOutboxCount).isEqualTo(3)
            assertThat(afterFinalReplay.unpublishedOutboxCount).isZero()
            assertThat(afterFinalReplay.withoutPublicationState()).isEqualTo(afterResume.withoutPublicationState())
        }

        @Test
        fun `mid-batch audit failure rolls back the batch and resumes without gaps or duplicates`() {
            val badge = newId()
            val awards = List(5) { grant(badge) }.sortedBy { it.grant.awardId.toString() }
            val untouched = grant(newId())
            val firstBatchIds = awards.take(2).map { it.grant.awardId }.toSet()
            val remainingIds = awards.drop(2).map { it.grant.awardId }.toSet()
            // In batch 2 ([awards[2], awards[3]]), fail audit insert on awards[3] after outbox insert.
            val failTarget = awards[3].grant.awardId
            val reject = "ADD CONSTRAINT reject_target CHECK (target_id <> '$failTarget')"
            db.sql("ALTER TABLE admin_audit_record $reject").update()
            try {
                assertThrows<DataIntegrityViolationException> {
                    deactivation(2).deactivate(badge, cause, evidence, actor)
                }
            } finally {
                db.sql("ALTER TABLE admin_audit_record DROP CONSTRAINT reject_target").update()
            }

            // Immediately after interruption: batch 1 stays committed while both awards in batch 2 rolled back cleanly.
            val afterInterruption = BadgeRevocationReconciliation.verify(db, firstBatchIds, evidence, actor.userId)
            assertThat(BadgeRevocationReconciliation.activeAwardIds(db, badge))
                .containsExactlyInAnyOrderElementsOf(remainingIds)
            assertThat(store.find(untouched.grant.awardId)!!.revocation).isNull()

            // Relay batch 1 so published and unpublished revocation events are both checked after resume.
            BadgeRevocationReconciliation.relayPending(db, transactionManager)

            // After resume with distinct evidence/actor: batch 1 keeps original audit inputs, resumed awards use new.
            val resumedEvidence = newId()
            val resumedActor = RevocationActor(newId(), newId())
            val expectedAfterResume =
                firstBatchIds.associateWith { ExpectedRevocationAudit(evidence, actor.userId) } +
                    remainingIds.associateWith { ExpectedRevocationAudit(resumedEvidence, resumedActor.userId) }
            assertThat(deactivation(2).deactivate(badge, cause, resumedEvidence, resumedActor)).isEqualTo(3)
            val afterResume = BadgeRevocationReconciliation.verify(db, expectedAfterResume)
            assertThat(afterResume.publishedOutboxCount).isEqualTo(2)
            assertThat(afterResume.unpublishedOutboxCount).isEqualTo(3)
            assertThat(BadgeRevocationReconciliation.activeAwardIds(db, badge)).isEmpty()
            firstBatchIds.forEach { awardId ->
                assertThat(afterResume.identityByAwardId()[awardId])
                    .isEqualTo(afterInterruption.identityByAwardId()[awardId])
            }
            afterResume.outbox.forEach { entry ->
                assertThat(RewardEventContract.validate("badge.award.revoked.v1", entry.payload)).isEmpty()
            }

            // After completion re-invocation (same and new causation IDs): no duplicate events or audit rows.
            assertThat(deactivation(2).deactivate(badge, cause, resumedEvidence, resumedActor)).isZero()
            assertThat(deactivation(2).deactivate(badge, newId(), newId(), actor)).isZero()
            assertThat(BadgeRevocationReconciliation.verify(db, expectedAfterResume)).isEqualTo(afterResume)

            BadgeRevocationReconciliation.relayPending(db, transactionManager)
            assertThat(deactivation(2).deactivate(badge, cause, resumedEvidence, resumedActor)).isZero()
            val afterFinalReplay = BadgeRevocationReconciliation.verify(db, expectedAfterResume)
            assertThat(afterFinalReplay.publishedOutboxCount).isEqualTo(5)
            assertThat(afterFinalReplay.unpublishedOutboxCount).isZero()
            assertThat(afterFinalReplay.withoutPublicationState()).isEqualTo(afterResume.withoutPublicationState())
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
