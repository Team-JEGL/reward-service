package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.github.teamjegl.reward.adapter.kafka.DefinitionExposureRelay
import com.github.teamjegl.reward.adapter.kafka.RewardOutboxRelay
import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.ChangeDefinitionExposure
import com.github.teamjegl.reward.application.DefinitionExposureEvents
import com.github.teamjegl.reward.application.DefinitionExposureRepublishStore
import com.github.teamjegl.reward.application.DefinitionExposureSettings
import com.github.teamjegl.reward.application.DefinitionExposureStore
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.GrantTitle
import com.github.teamjegl.reward.application.RepublishDefinitionExposure
import com.github.teamjegl.reward.application.RewardOutbox
import com.github.teamjegl.reward.application.TitleAwardStore
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.producer.ProducerRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doAnswer
import org.mockito.Mockito.mock
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.CompletableFuture

/**
 * What consumers keep while a kind is turned OFF and ON again. Records leave through the real relays into
 * [ConsumerModel], which follows the merge rules of the contract.
 */
@Suppress("LongParameterList")
@SpringBootTest(
    properties = [
        "spring.flyway.schemas=exposure_toggle_test",
        "spring.datasource.hikari.schema=exposure_toggle_test",
    ],
)
class DefinitionExposureToggleTest
    @Autowired
    constructor(
        private val store: DefinitionExposureStore,
        private val runs: DefinitionExposureRepublishStore,
        private val badges: BadgeAwardStore,
        private val titles: TitleAwardStore,
        private val outbox: RewardOutbox,
        private val transaction: TransactionTemplate,
        private val db: JdbcClient,
    ) {
        private val fixture = DefinitionExposureFixture(db)
        private val consumer = ConsumerModel()

        @BeforeEach
        fun clear() = fixture.clear()

        @ParameterizedTest
        @CsvSource("false,false", "true,false", "false,true", "true,true")
        fun `each kind publishes its state only while its own switch is on`(
            badgeOn: Boolean,
            titleOn: Boolean,
        ) {
            val app = Reward(badgeOn, titleOn, newId())
            for ((kind, on) in mapOf(DefinitionKind.BADGE to badgeOn, DefinitionKind.TITLE to titleOn)) {
                val public = fixture.define(kind)
                val hidden = fixture.define(kind, visibility = "HIDDEN")
                app.grant(kind, public)
                app.grant(kind, hidden)

                // Parsed from the stored payload, so an explicit null would count as a present key.
                val data = fixture.grantEvents(kind).map { it.path("data") }
                assertThat(data).isNotEmpty().allMatch { it.has("definitionExposure") == on }
                if (on) {
                    val sent = data.map { it.path("definitionExposure") }.toSet()
                    assertThat(sent.map { it.path("visibility").asText() to it.path("version").asLong() })
                        .containsExactlyInAnyOrder(
                            "PUBLIC" to store.find(kind, public)!!.version,
                            "HIDDEN" to store.find(kind, hidden)!!.version,
                        )
                }
                app.change(kind, public, ConditionVisibility.HIDDEN)
                app.relayAll()
                assertThat(consumer.known(kind)).isEqualTo(if (on) setOf(public, hidden) else emptySet<UUID>())
                assertThat(fixture.stateEvents(kind).isNotEmpty()).isEqualTo(on)
            }
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `a definition corrected before the first activation is never sent as public`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            val off = Reward()
            off.grant(kind, id)
            off.relayAll()
            assertThat(consumer.visibility(kind, id)).isNull()

            fixture.set(kind, id, "condition_visibility = 'HIDDEN'")
            val on = Reward(badge = true, title = true, run = newId())
            on.grant(kind, id)
            on.relayAll()
            assertThat(consumer.history(kind, id)).isNotEmpty().containsOnly("HIDDEN")
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `consumers keep public through OFF until a republication after reactivation`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            Reward(badge = true, title = true, run = newId()).relayAll()
            assertThat(consumer.visibility(kind, id)).isEqualTo("PUBLIC")

            val off = Reward()
            off.change(kind, id, ConditionVisibility.HIDDEN)
            off.grant(kind, id)
            off.relayAll()
            // Limit: an omitted field or event does not withdraw a state.
            assertThat(consumer.visibility(kind, id)).isEqualTo("PUBLIC")

            // Turning the switch on alone sends nothing for a definition that is not granted or changed.
            Reward(badge = true, title = true).relayAll()
            assertThat(consumer.visibility(kind, id)).isEqualTo("PUBLIC")

            Reward(badge = true, title = true, run = newId()).relayAll()
            assertThat(consumer.visibility(kind, id)).isEqualTo("HIDDEN")
            assertThat(consumer.version(kind, id)).isEqualTo(store.find(kind, id)!!.version)
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `the first grant after reactivation also carries the change made while off`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            Reward(badge = true, title = true, run = newId()).relayAll()
            Reward().change(kind, id, ConditionVisibility.HIDDEN)

            val on = Reward(badge = true, title = true)
            on.grant(kind, id)
            on.relayAll()
            assertThat(consumer.visibility(kind, id)).isEqualTo("HIDDEN")
        }

        @ParameterizedTest
        @EnumSource(DefinitionKind::class)
        fun `a hidden state relayed before turning off stays in effect`(kind: DefinitionKind) {
            val id = fixture.define(kind)
            val on = Reward(badge = true, title = true, run = newId())
            on.relayAll()
            on.change(kind, id, ConditionVisibility.HIDDEN)
            on.relayAll()

            val off = Reward()
            off.grant(kind, id)
            off.relayAll()
            assertThat(consumer.visibility(kind, id)).isEqualTo("HIDDEN")
        }

        @ParameterizedTest
        @CsvSource("BADGE,false", "BADGE,true", "TITLE,false", "TITLE,true")
        fun `an unsent state from before OFF is held and removing it avoids the outdated value`(
            kind: DefinitionKind,
            removed: Boolean,
        ) {
            val id = fixture.define(kind, visibility = "HIDDEN")
            Reward(badge = true, title = true).change(kind, id, ConditionVisibility.PUBLIC)
            val off = Reward()
            off.change(kind, id, ConditionVisibility.HIDDEN)
            off.relayAll()
            assertThat(consumer.visibility(kind, id)).isNull()

            // The README removes unsent state events before a kind is turned on again.
            if (removed) db.sql("DELETE FROM outbox_event WHERE published_at IS NULL AND lane <> 'DEFAULT'").update()
            Reward(badge = true, title = true, run = newId()).relayAll()
            assertThat(consumer.history(kind, id))
                .isEqualTo(if (removed) listOf("HIDDEN") else listOf("PUBLIC", "HIDDEN"))
        }

        /** Reward with one combination of settings, as after a restart. */
        private inner class Reward(
            badge: Boolean = false,
            title: Boolean = false,
            run: UUID? = null,
        ) {
            private val runId = run?.toString().orEmpty()
            private val settings = DefinitionExposureSettings("$badge", "$title", runId, runId, 2)
            private val events = DefinitionExposureEvents(store, outbox, settings)
            private val changes = ChangeDefinitionExposure(store, events)
            private val systemBadges = GrantSystemBadge(badges, outbox, events)
            private val automaticBadges = GrantBadge(badges, outbox, events)
            private val grantTitle = GrantTitle(titles, outbox, events)
            private val mainRelay = RewardOutboxRelay(db, consumer.kafka())
            private val stateRelay =
                DefinitionExposureRelay(settings, mainRelay, RepublishDefinitionExposure(store, runs, outbox, settings))

            fun change(
                kind: DefinitionKind,
                id: UUID,
                visibility: ConditionVisibility,
            ) = transaction.executeWithoutResult { changes.change(kind, id, visibility, true) }

            /** Uses every grant path of the kind. */
            fun grant(
                kind: DefinitionKind,
                id: UUID,
            ) = transaction.executeWithoutResult {
                if (kind == DefinitionKind.TITLE) {
                    grantTitle.grant(TitleGrant(UUID.randomUUID(), newId(), id))
                } else {
                    val display = BadgeVisibility.PUBLIC
                    val source = BadgeSourceType.LEVEL_INCREASE
                    checkNotNull(systemBadges.grant(SystemBadgeGrant(newId(), id, newId(), null, display, newId())))
                    checkNotNull(
                        automaticBadges.grant(
                            BadgeGrant(newId(), id, newId(), null, display, source, newId()),
                            newId(),
                        ),
                    )
                }
            }

            fun relayAll() =
                repeat(RELAY_ROUNDS) {
                    transaction.executeWithoutResult { mainRelay.publish() }
                    transaction.executeWithoutResult { stateRelay.relayBadges() }
                    transaction.executeWithoutResult { stateRelay.relayTitles() }
                }
        }

        companion object {
            private const val RELAY_ROUNDS = 12

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }

/**
 * Consumer rules of D-V41-132 as user-service applies them: a processed event ID is ignored, an absent field changes
 * nothing, the highest version wins and HIDDEN wins within one version. It does not replace a test against the service.
 */
private class ConsumerModel {
    private val inbox = mutableSetOf<String>()
    private val states = mutableMapOf<Pair<DefinitionKind, UUID>, Pair<String, Long>>()
    private val received = mutableListOf<Triple<DefinitionKind, UUID, String>>()

    fun kafka(): KafkaTemplate<String, String> {
        @Suppress("UNCHECKED_CAST")
        val kafka = mock(KafkaTemplate::class.java) as KafkaTemplate<String, String>
        doAnswer { call ->
            consume(call.getArgument<ProducerRecord<String, String>>(0))
            CompletableFuture.completedFuture(null)
        }.`when`(kafka).send(any<ProducerRecord<String, String>>())
        return kafka
    }

    fun visibility(
        kind: DefinitionKind,
        id: UUID,
    ) = states[kind to id]?.first

    fun version(
        kind: DefinitionKind,
        id: UUID,
    ) = states[kind to id]?.second

    fun known(kind: DefinitionKind) =
        states.keys
            .filter { it.first == kind }
            .map { it.second }
            .toSet()

    fun history(
        kind: DefinitionKind,
        id: UUID,
    ) = received.filter { it.first == kind && it.second == id }.map { it.third }

    private fun consume(record: ProducerRecord<String, String>) {
        val event = RewardEventContract.json.readTree(record.value())
        if (!inbox.add(event.path("id").asText())) return
        val kind = if (record.topic() == "title.award.events") DefinitionKind.TITLE else DefinitionKind.BADGE
        val data = event.path("data")
        val granted = event.path("type").asText().endsWith(".granted.v1")
        val state: JsonNode = (if (granted) data.get("definitionExposure") else data) ?: return
        val id = UUID.fromString(data.path("${kind.name.lowercase()}Id").asText())
        val next = state.path("visibility").asText() to state.path("version").asLong()
        received += Triple(kind, id, next.first)
        val stored = states[kind to id]
        val wins =
            stored == null || next.second > stored.second || (next.second == stored.second && next.first == "HIDDEN")
        if (wins) states[kind to id] = next
    }
}
