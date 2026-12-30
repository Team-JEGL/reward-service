package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.ChangeDefinitionExposure
import com.github.teamjegl.reward.application.DeactivateBadge
import com.github.teamjegl.reward.application.DeactivateTitle
import com.github.teamjegl.reward.application.DefinitionExposureStore
import com.github.teamjegl.reward.application.DefinitionNotFound
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.GrantTitle
import com.github.teamjegl.reward.application.RegisterBadge
import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.domain.BadgeDraft
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.DefinitionStatus
import com.github.teamjegl.reward.domain.ExposureVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** The published state follows one rule, and its version rises with every change whoever makes it. */
@Suppress("TooManyFunctions", "LongParameterList")
@SpringBootTest(
    properties = [
        "spring.flyway.schemas=exposure_publish_test",
        "spring.datasource.hikari.schema=exposure_publish_test",
        "reward.badge.revocation.enabled=true",
        "reward.title.revocation.enabled=true",
        "reward.badge.definition-exposure.enabled=true",
        "reward.title.definition-exposure.enabled=true",
    ],
)
class DefinitionExposurePublishTest
    @Autowired
    constructor(
        private val exposures: DefinitionExposureStore,
        private val change: ChangeDefinitionExposure,
        private val register: RegisterBadge,
        private val badges: BadgeAwardStore,
        private val grantBadge: GrantSystemBadge,
        private val grantTitle: GrantTitle,
        private val deactivateBadge: DeactivateBadge,
        private val deactivateTitle: DeactivateTitle,
        private val transaction: TransactionTemplate,
        private val db: JdbcClient,
    ) {
        private val fixture = DefinitionExposureFixture(db)
        private val actor = RevocationActor(newId(), newId())

        @BeforeEach
        fun clear() = fixture.clear()

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `only an active, public, launched definition with a code is public`(kind: DefinitionKind) {
            val shown = listOf(true, false)
            val launches = shown.flatMap { active -> shown.flatMap { open -> shown.map { Triple(active, open, it) } } }
            for ((active, open, launched) in launches) {
                for (code in listOf(fixture.nextCode(kind), null)) {
                    val status = if (active) "ACTIVE" else "INACTIVE"
                    val id = fixture.define(kind, status, if (open) "PUBLIC" else "HIDDEN", launched, code)
                    val public = active && open && launched && code != null
                    assertThat(state(kind, id).visibility)
                        .describedAs("active=$active open=$open launched=$launched code=$code")
                        .isEqualTo(if (public) ExposureVisibility.PUBLIC else ExposureVisibility.HIDDEN)
                }
            }
        }

        @Test
        fun `a definition registered by its first grant stays hidden until one update classifies it`() {
            val badge = newId()
            grantBadge(badge)
            assertThat(state(DefinitionKind.BADGE, badge).visibility).isEqualTo(ExposureVisibility.HIDDEN)
            fixture.set(DefinitionKind.BADGE, badge, "status = 'ACTIVE'")
            assertThat(state(DefinitionKind.BADGE, badge).visibility).isEqualTo(ExposureVisibility.HIDDEN)
            grantBadge(badge)
            assertThat(fixture.grantEvents(DefinitionKind.BADGE).map { it.at(GRANT_VISIBILITY).asText() })
                .containsExactly("HIDDEN", "HIDDEN")

            // The README procedure sets every exposure input together with the code.
            val classify = "rarity = 'RARE', condition_visibility = 'HIDDEN', launch_flag = FALSE"
            fixture.set(DefinitionKind.BADGE, badge, "code = 'BXX99', $classify")
            assertThat(state(DefinitionKind.BADGE, badge).visibility).isEqualTo(ExposureVisibility.HIDDEN)
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `direct SQL raises the version for every exposure input and for nothing else`(kind: DefinitionKind) {
            val id = fixture.define(kind, code = null)
            val changes =
                listOf(
                    "code = '${fixture.nextCode(kind)}'",
                    "condition_visibility = 'HIDDEN'",
                    "condition_visibility = 'PUBLIC'",
                    "launch_flag = FALSE",
                    "launch_flag = TRUE",
                    "status = 'INACTIVE'",
                )
            for (assignment in changes) {
                val before = state(kind, id)
                fixture.set(kind, id, assignment)
                val after = state(kind, id)
                assertThat(after.version).describedAs(assignment).isGreaterThan(before.version)
                assertThat(after.changedAt).describedAs(assignment).isAfter(before.changedAt)
                fixture.set(kind, id, assignment)
                assertThat(state(kind, id)).describedAs("repeated $assignment").isEqualTo(after)
            }
            val current = state(kind, id)
            val unrelated =
                listOf("rarity = 'EPIC'", "names = '{\"en\":\"Other\"}'", "appearance_version = 2") +
                    "exposure_changed_at = now() + interval '1 day'"
            unrelated.forEach { fixture.set(kind, id, it) }
            assertThat(state(kind, id)).isEqualTo(current)
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `a version never goes back, not even after deletion and registration`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            fixture.set(kind, id, "launch_flag = FALSE")
            val before = state(kind, id)
            assertThrows<DataIntegrityViolationException> { fixture.set(kind, id, "exposure_version = 1") }
            fixture.set(kind, id, "exposure_version = DEFAULT")
            val raised = state(kind, id)
            assertThat(raised.version).isGreaterThan(before.version)
            assertThat(raised.changedAt).isAfter(before.changedAt)

            db.sql("DELETE FROM ${fixture.table(kind)} WHERE id = ?").param(id).update()
            fixture.define(kind, id = id)
            assertThat(state(kind, id).version).isGreaterThan(raised.version)
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `a change records one event with the new state and an unchanged value records none`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            val hidden = change.change(kind, id, ConditionVisibility.HIDDEN, true)
            assertThat(change.change(kind, id, ConditionVisibility.HIDDEN, true)).isEqualTo(hidden)
            change.change(kind, id, ConditionVisibility.PUBLIC, true)
            change.change(kind, id, ConditionVisibility.PUBLIC, false)

            val events = fixture.stateEvents(kind)
            assertThat(events.map { it.visibility() }).containsExactly("HIDDEN", "PUBLIC", "HIDDEN")
            assertThat(events.map { it.version() }).isSorted().doesNotHaveDuplicates()
            assertThat(events.first().version()).isEqualTo(hidden.version)
            assertThat(events.first().at("/data/changedAt").asText()).isEqualTo(hidden.changedAt.toString())
            assertThat(events.last().version()).isEqualTo(state(kind, id).version)
            assertThrows<DefinitionNotFound> { change.change(kind, newId(), ConditionVisibility.PUBLIC, true) }
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `a rolled back change records no event and keeps the version`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            val before = state(kind, id)
            transaction.executeWithoutResult {
                change.change(kind, id, ConditionVisibility.HIDDEN, true)
                it.setRollbackOnly()
            }
            assertThat(state(kind, id)).isEqualTo(before)
            assertThat(fixture.stateEvents(kind)).isEmpty()
        }

        @Test
        fun `registration and deactivation record the state and a repeated deactivation does not`() {
            val draft = BadgeDraft("BXX1", mapOf("en" to "Fake"), ConditionVisibility.PUBLIC, DefinitionStatus.ACTIVE)
            register.register(draft)
            assertThat(fixture.stateEvents(DefinitionKind.BADGE).map { it.visibility() }).containsExactly("PUBLIC")
            grantBadge(draft.badgeId)
            repeat(2) { deactivateBadge.deactivate(draft.badgeId, newId(), newId(), actor) }
            val badgeEvents = fixture.stateEvents(DefinitionKind.BADGE)
            assertThat(badgeEvents.map { it.visibility() }).containsExactly("PUBLIC", "HIDDEN")

            val title = fixture.define(DefinitionKind.TITLE)
            grantTitle.grant(TitleGrant(UUID.randomUUID(), newId(), title))
            repeat(2) { deactivateTitle.deactivate(title, newId(), newId(), actor) }
            assertThat(fixture.stateEvents(DefinitionKind.TITLE).map { it.visibility() }).containsExactly("HIDDEN")

            val revoked =
                db
                    .sql("SELECT payload FROM outbox_event WHERE payload LIKE '%award.revoked.v1%'")
                    .query(String::class.java)
                    .list()
            assertThat(revoked).hasSize(2).noneMatch { checkNotNull(it).contains("definitionExposure") }
        }

        @Test
        fun `granted events carry the state apart from the display setting`() {
            val badge = fixture.define(DefinitionKind.BADGE, visibility = "HIDDEN")
            grantBadge(badge)
            val event = fixture.grantEvents(DefinitionKind.BADGE).single()
            assertThat(event.at("/data/badgeVisibility").asText()).isEqualTo("PUBLIC")
            assertThat(event.at(GRANT_VISIBILITY).asText()).isEqualTo("HIDDEN")
            assertThat(event.at(GRANT_VERSION).asLong()).isEqualTo(state(DefinitionKind.BADGE, badge).version)

            val title = fixture.define(DefinitionKind.TITLE)
            grantTitle.grant(TitleGrant(UUID.randomUUID(), newId(), title))
            val titleEvent = fixture.grantEvents(DefinitionKind.TITLE).single()
            assertThat(titleEvent.at(GRANT_VISIBILITY).asText()).isEqualTo("PUBLIC")
            assertThat(titleEvent.at(GRANT_VERSION).asLong()).isEqualTo(state(DefinitionKind.TITLE, title).version)
            assertThat(titleEvent.at("/data/version").asInt()).isEqualTo(1)
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `concurrent grants and changes leave the current state under the highest version`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            val rounds = 20
            val ready = CountDownLatch(THREADS)
            Executors.newFixedThreadPool(THREADS).use { executor ->
                val work =
                    List(THREADS) { thread ->
                        executor.submit {
                            ready.countDown()
                            check(ready.await(10, TimeUnit.SECONDS))
                            repeat(rounds) { round ->
                                when (thread) {
                                    0 -> change.change(kind, id, ConditionVisibility.entries[round % 2], true)
                                    1 -> fixture.set(kind, id, "launch_flag = NOT launch_flag")
                                    else -> grant(kind, id)
                                }
                            }
                        }
                    }
                work.forEach { it.get(60, TimeUnit.SECONDS) }
            }
            val final = change.change(kind, id, ConditionVisibility.HIDDEN, true)

            val grants =
                fixture.grantEvents(kind).map {
                    it.at(GRANT_VERSION).asLong() to it.at(GRANT_VISIBILITY).asText()
                }
            val changes = fixture.stateEvents(kind).map { it.version() to it.visibility() }
            assertThat(grants).hasSize((THREADS - 2) * rounds)
            val all = (grants + changes).toSet()
            // One version never stands for two states.
            assertThat(all.map { it.first }).doesNotHaveDuplicates()
            assertThat(all.maxBy { it.first }).isEqualTo(final.version to final.visibility.name)
        }

        private fun state(
            kind: DefinitionKind,
            id: UUID,
        ) = checkNotNull(exposures.find(kind, id))

        private fun grant(
            kind: DefinitionKind,
            id: UUID,
        ) {
            if (kind == DefinitionKind.BADGE) {
                grantBadge(id)
            } else {
                grantTitle.grant(TitleGrant(UUID.randomUUID(), newId(), id))
            }
        }

        private fun grantBadge(badge: UUID) {
            val grant = SystemBadgeGrant(newId(), badge, newId(), null, BadgeVisibility.PUBLIC, newId())
            checkNotNull(grantBadge.grant(grant))
            checkNotNull(badges.find(grant.awardId))
        }

        companion object {
            private const val THREADS = 4
            private const val GRANT_VISIBILITY = "/data/definitionExposure/visibility"
            private const val GRANT_VERSION = "/data/definitionExposure/version"

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
