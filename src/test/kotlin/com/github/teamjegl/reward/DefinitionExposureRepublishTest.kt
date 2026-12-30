package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.ChangeDefinitionExposure
import com.github.teamjegl.reward.application.DefinitionExposureRepublishStore
import com.github.teamjegl.reward.application.DefinitionExposureSettings
import com.github.teamjegl.reward.application.DefinitionExposureStore
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.GrantTitle
import com.github.teamjegl.reward.application.RepublishDefinitionExposure
import com.github.teamjegl.reward.application.RewardOutbox
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/** Republication with the default settings of the application: both kinds OFF and no run ID. */
@Suppress("LongParameterList")
@SpringBootTest(
    properties = [
        "spring.flyway.schemas=exposure_republish_test",
        "spring.datasource.hikari.schema=exposure_republish_test",
    ],
)
class DefinitionExposureRepublishTest
    @Autowired
    constructor(
        private val defaults: DefinitionExposureSettings,
        private val change: ChangeDefinitionExposure,
        private val store: DefinitionExposureStore,
        private val runs: DefinitionExposureRepublishStore,
        private val outbox: RewardOutbox,
        private val transaction: TransactionTemplate,
        private val db: JdbcClient,
        private val grantBadge: GrantBadge,
        private val grantSystemBadge: GrantSystemBadge,
        private val grantTitle: GrantTitle,
    ) {
        private val fixture = DefinitionExposureFixture(db)

        @BeforeEach
        fun clear() = fixture.clear()

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `a change while off records no event and a later run publishes the current state`(kind: DefinitionKind) {
            assertThat(defaults.enabled(kind)).isFalse()
            assertThat(defaults.republishId(kind)).isNull()
            val id = fixture.define(kind)
            val changed = change.change(kind, id, ConditionVisibility.HIDDEN, true)
            assertThat(fixture.stateEvents(kind)).isEmpty()

            runToEnd(kind, republish(kind, newId()))

            val event = fixture.stateEvents(kind).single()
            assertThat(event.version()).isEqualTo(changed.version)
            assertThat(event.visibility()).isEqualTo("HIDDEN")
            assertThat(event.at("/data/changedAt").asText()).isEqualTo(changed.changedAt.toString())
        }

        @Test
        fun `the default configuration omits the state from every granted event`() {
            val badge = fixture.define(DefinitionKind.BADGE)
            val title = fixture.define(DefinitionKind.TITLE)
            grantSystemBadge.grant(SystemBadgeGrant(newId(), badge, newId(), null, BadgeVisibility.PUBLIC, newId()))
            val source = BadgeSourceType.LEVEL_INCREASE
            grantBadge.grant(
                BadgeGrant(newId(), badge, newId(), null, BadgeVisibility.PUBLIC, source, newId()),
                newId(),
            )
            grantTitle.grant(TitleGrant(UUID.randomUUID(), newId(), title))

            val events = DefinitionKind.entries.flatMap(fixture::grantEvents)
            assertThat(events).hasSize(3)
            assertThat(events).noneMatch { it.path("data").has("definitionExposure") }
        }

        @Test
        fun `a kind that is off or has no run ID records nothing`() {
            DefinitionKind.entries.forEach { fixture.define(it) }
            val badgeOnly = republish(DefinitionKind.BADGE, newId())
            step(badgeOnly, DefinitionKind.TITLE)
            assertThat(fixture.stateEvents(DefinitionKind.TITLE)).isEmpty()
            step(badgeOnly, DefinitionKind.BADGE)
            assertThat(fixture.stateEvents(DefinitionKind.BADGE)).hasSize(1)

            step(service(settings(title = "false", titleRun = newId().toString())), DefinitionKind.TITLE)
            step(service(settings(title = "true")), DefinitionKind.TITLE)
            assertThat(fixture.stateEvents(DefinitionKind.TITLE)).isEmpty()
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `each small batch waits until the previous one is relayed`(kind: DefinitionKind) {
            val ids = List(5) { fixture.define(kind) }.sortedBy { it.toString() }
            val service = republish(kind, newId())
            repeat(3) { step(service, kind) }
            assertThat(fixture.stateEvents(kind)).hasSize(2)
            fixture.markRelayed()
            repeat(3) { step(service, kind) }
            assertThat(fixture.stateEvents(kind)).hasSize(4)
            assertThat(completed()).isZero()
            runToEnd(kind, service)
            val events = fixture.stateEvents(kind)
            assertThat(events.map { it.path("partitionkey").asText() }).isEqualTo(ids.map { it.toString() })
            assertThat(completed()).isEqualTo(1)
        }

        @Test
        fun `an interrupted batch rolls back and a restart resumes behind the last committed batch`() {
            val kind = DefinitionKind.BADGE
            val ids = List(5) { fixture.define(kind) }.sortedBy { it.toString() }
            val run = newId()
            step(republish(kind, run), kind)
            fixture.markRelayed()
            val reject = "ADD CONSTRAINT reject_event CHECK (partition_key <> '${ids[3]}')"
            db.sql("ALTER TABLE outbox_event $reject").update()
            try {
                assertThrows<DataIntegrityViolationException> { step(republish(kind, run), kind) }
            } finally {
                db.sql("ALTER TABLE outbox_event DROP CONSTRAINT reject_event").update()
            }
            assertThat(fixture.stateEvents(kind)).hasSize(2)

            runToEnd(kind, republish(kind, run))
            assertThat(fixture.stateEvents(kind).map { it.path("partitionkey").asText() })
                .isEqualTo(ids.map { it.toString() })
        }

        @Test
        fun `one run ID publishes once and a new one repeats the state under new event IDs`() {
            val kind = DefinitionKind.TITLE
            repeat(3) { fixture.define(kind) }
            val run = newId()
            repeat(2) { runToEnd(kind, republish(kind, run)) }
            val first = fixture.stateEvents(kind)
            assertThat(first).hasSize(3)

            runToEnd(kind, republish(kind, newId()))
            val second = fixture.stateEvents(kind).drop(3)
            assertThat(second.map { it.path("data") }).isEqualTo(first.map { it.path("data") })
            assertThat((first + second).map { it.path("id").asText() }).doesNotHaveDuplicates()
        }

        @Test
        fun `an instance that shares a run waits for the open batch and does not repeat it`() {
            val kind = DefinitionKind.BADGE
            repeat(6) { fixture.define(kind) }
            val run = newId()
            step(republish(kind, run), kind)
            fixture.markRelayed()
            Executors.newSingleThreadExecutor().use { executor ->
                val other =
                    checkNotNull(
                        transaction.execute {
                            // The run is read but its position has not moved yet.
                            checkNotNull(runs.open(kind, run))
                            val waiting = executor.submit { step(republish(kind, run), kind) }
                            assertThrows<TimeoutException> { waiting.get(1, TimeUnit.SECONDS) }
                            republish(kind, run).step(kind)
                            waiting
                        },
                    )
                other.get(30, TimeUnit.SECONDS)
            }
            assertThat(fixture.stateEvents(kind)).hasSize(4)
        }

        @ParameterizedTest
        @ValueSource(strings = ["", "TRUE", "yes", "1"])
        fun `only an explicit true turns a kind on`(value: String) {
            assertThat(settings(badge = value).enabled(DefinitionKind.BADGE)).isFalse()
            assertThat(settings(badge = " true ").enabled(DefinitionKind.BADGE)).isTrue()
            assertThat(settings(badge = "true").enabled(DefinitionKind.TITLE)).isFalse()
            assertThrows<IllegalArgumentException> { settings(titleRun = "not-a-uuid") }
            assertThrows<IllegalArgumentException> { DefinitionExposureSettings("", "", "", "", 0) }
        }

        private fun runToEnd(
            kind: DefinitionKind,
            service: RepublishDefinitionExposure,
        ) = repeat(6) {
            step(service, kind)
            fixture.markRelayed()
        }

        private fun step(
            service: RepublishDefinitionExposure,
            kind: DefinitionKind,
        ) = transaction.executeWithoutResult { service.step(kind) }

        private fun republish(
            kind: DefinitionKind,
            run: UUID,
        ) = service(
            if (kind == DefinitionKind.BADGE) {
                settings(badge = "true", badgeRun = run.toString())
            } else {
                settings(title = "true", titleRun = run.toString())
            },
        )

        private fun service(using: DefinitionExposureSettings) = RepublishDefinitionExposure(store, runs, outbox, using)

        private fun settings(
            badge: String = "false",
            title: String = "false",
            badgeRun: String = "",
            titleRun: String = "",
        ) = DefinitionExposureSettings(badge, title, badgeRun, titleRun, 2)

        private fun completed() =
            db
                .sql("SELECT count(*) FROM definition_exposure_republish WHERE completed_at IS NOT NULL")
                .query(Int::class.java)
                .single()

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
