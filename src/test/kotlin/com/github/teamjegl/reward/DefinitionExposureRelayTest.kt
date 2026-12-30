package com.github.teamjegl.reward

import com.github.teamjegl.reward.adapter.kafka.DefinitionExposureRelay
import com.github.teamjegl.reward.adapter.kafka.RewardOutboxRelay
import com.github.teamjegl.reward.application.BADGE_AWARD_TOPIC
import com.github.teamjegl.reward.application.ChangeDefinitionExposure
import com.github.teamjegl.reward.application.CompletionReward
import com.github.teamjegl.reward.application.DefinitionExposureSettings
import com.github.teamjegl.reward.application.GrantCompletionReward
import com.github.teamjegl.reward.application.RepublishDefinitionExposure
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.producer.ProducerRecord
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doAnswer
import org.mockito.Mockito.mock
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** The scheduled relays of one application whose title topic does not answer. */
@DirtiesContext
@SpringBootTest(
    properties = [
        "spring.flyway.schemas=exposure_relay_test",
        "spring.datasource.hikari.schema=exposure_relay_test",
        "spring.kafka.listener.auto-startup=false",
        "reward.badge.definition-exposure.enabled=true",
        "reward.title.definition-exposure.enabled=true",
        "reward.title.definition-exposure.republish-id=01a22161-fe80-7000-8000-00000000b001",
    ],
)
class DefinitionExposureRelayTest
    @Autowired
    constructor(
        private val change: ChangeDefinitionExposure,
        private val grants: GrantCompletionReward,
        private val db: JdbcClient,
    ) {
        @MockitoBean
        private lateinit var kafka: KafkaTemplate<String, String>

        private val fixture = DefinitionExposureFixture(db)
        private val titleTopic = CountDownLatch(1)

        @AfterEach
        fun release() = titleTopic.countDown()

        @Test
        fun `a blocked title state event holds back neither badge state nor badge and XP events`() {
            val blocked = CountDownLatch(1)
            doAnswer { call ->
                if (call.getArgument<ProducerRecord<String, String>>(0).topic() == "title.award.events") {
                    blocked.countDown()
                    check(titleTopic.await(60, TimeUnit.SECONDS))
                }
                CompletableFuture.completedFuture(null)
            }.`when`(kafka).send(any<ProducerRecord<String, String>>())
            val title = fixture.define(DefinitionKind.TITLE)
            change.change(DefinitionKind.TITLE, title, ConditionVisibility.HIDDEN, true)
            assertThat(blocked.await(20, TimeUnit.SECONDS)).isTrue()

            val badge = fixture.define(DefinitionKind.BADGE)
            change.change(DefinitionKind.BADGE, badge, ConditionVisibility.HIDDEN, true)
            val user = newId()
            val completion = CompletionReward(newId(), newId(), user, 5, 0, badgeIds = setOf(badge))
            grants.grant(completion)

            await().atMost(Duration.ofSeconds(20)).untilAsserted {
                assertThat(topics("published_at IS NOT NULL"))
                    .containsExactlyInAnyOrder(BADGE_AWARD_TOPIC, BADGE_AWARD_TOPIC, "reward.experience.events")
            }
            // A republication may have recorded the same title again.
            assertThat(topics("published_at IS NULL")).containsOnly("title.award.events")

            titleTopic.countDown()
            await().atMost(Duration.ofSeconds(20)).untilAsserted {
                assertThat(topics("published_at IS NULL")).isEmpty()
            }

            // Without its progress record the configured run starts again and repeats the title state.
            val relayed = fixture.stateEvents(DefinitionKind.TITLE).size
            db.sql("DELETE FROM definition_exposure_republish").update()
            await().atMost(Duration.ofSeconds(20)).untilAsserted {
                assertThat(fixture.stateEvents(DefinitionKind.TITLE)).hasSizeGreaterThan(relayed)
            }
        }

        @Test
        fun `a kind that is off is neither relayed nor republished`() {
            val relay = mock(RewardOutboxRelay::class.java)
            val republish = mock(RepublishDefinitionExposure::class.java)
            val off = DefinitionExposureRelay(DefinitionExposureSettings("false", "", "", "", 1), relay, republish)
            off.relayBadges()
            off.relayTitles()
            verifyNoInteractions(relay, republish)
        }

        private fun topics(filter: String): List<String> =
            db.sql("SELECT topic FROM outbox_event WHERE $filter").query { row, _ -> row.getString("topic") }.list()

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) {
                TestDatabase.register(registry)
                registry.add("reward.kafka.enabled") { true }
            }
        }
    }
