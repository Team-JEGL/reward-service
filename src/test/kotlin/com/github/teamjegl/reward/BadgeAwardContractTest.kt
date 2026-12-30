package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.node.ObjectNode
import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.DefinitionExposureEvents
import com.github.teamjegl.reward.application.DefinitionExposureSettings
import com.github.teamjegl.reward.application.DefinitionExposureStore
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.RewardResultEvent
import com.github.teamjegl.reward.application.SKIPPED_BADGE_GRANTS
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import tools.jackson.databind.json.JsonMapper
import java.io.File
import java.time.Instant
import java.util.UUID

class BadgeAwardContractTest {
    // Default settings publish no definition state, so the emitted event matches the fixture without the field.
    private val exposures =
        DefinitionExposureEvents(
            mock(DefinitionExposureStore::class.java),
            outbox = { error("Unexpected outbox append") },
            settings = DefinitionExposureSettings("false", "false", "", "", 1),
        )

    @Test
    fun `producer matches the notification consumer fixture`() {
        val json = RewardEventContract.json
        val fixture = json.readTree(File("contracts/events/examples/badge.award.granted.v1/valid-reward-producer.json"))
        val data = fixture.path("data")
        val systemGrant =
            SystemBadgeGrant(
                UUID.fromString(data.path("awardId").asText()),
                UUID.fromString(data.path("badgeId").asText()),
                UUID.fromString(data.path("userId").asText()),
                null,
                BadgeVisibility.PUBLIC,
                UUID.fromString(data.at("/source/id").asText()),
            )
        val grant = systemGrant.toBadgeGrant()
        val store = mock(BadgeAwardStore::class.java)
        `when`(store.insert(grant)).thenReturn(BadgeAward(grant, 1, Instant.parse(fixture.path("time").asText())))
        val events = mutableListOf<RewardResultEvent>()
        GrantSystemBadge(store, outbox = { events.add(it) }, exposures = exposures).grant(systemGrant)

        val emitted = events.single()
        val record =
            ConsumerRecord(
                emitted.topic,
                0,
                0,
                emitted.partitionKey.toString(),
                JsonMapper().writeValueAsString(emitted.envelope),
            )
        record.headers().add("content-type", "application/cloudevents+json".toByteArray())
        val event = RewardEventContract.verify(record, "badge.award.granted.v1", "award", null, null)
        RewardEventContract.verifyEnvelope110(event)
        (event as ObjectNode).replace("id", fixture.path("id"))
        assertThat(event).isEqualTo(fixture)
    }

    @Test
    fun `automatic grant path rejects ADMIN_GRANT and invalid causation before persistence`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
        val levelGrant =
            BadgeGrant(id, id, id, "example-tier", BadgeVisibility.HIDDEN, BadgeSourceType.LEVEL_INCREASE, id)
        val adminGrant = levelGrant.copy(sourceType = BadgeSourceType.ADMIN_GRANT)
        val store = mock(BadgeAwardStore::class.java)
        val service = GrantBadge(store, outbox = { error("Unexpected outbox append") }, exposures = exposures)
        assertThrows<IllegalArgumentException> { service.grant(levelGrant, UUID.randomUUID()) }
        assertThrows<IllegalArgumentException> { service.grant(adminGrant, id) }
        verifyNoInteractions(store)
    }

    @Test
    fun `injected meter registry receives skipped unlaunched badge counts`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
        val grant = BadgeGrant(id, id, id, null, BadgeVisibility.PUBLIC, BadgeSourceType.LEVEL_INCREASE, id)
        val store = mock(BadgeAwardStore::class.java)
        `when`(store.launched(id)).thenReturn(false)
        val registry = SimpleMeterRegistry()
        val service = GrantBadge(store, { error("Unexpected outbox append") }, exposures, registry)

        assertThat(service.grant(grant, id)).isNull()
        assertThat(
            registry
                .find(SKIPPED_BADGE_GRANTS)
                .tags("reason", "UNLAUNCHED", "source", BadgeSourceType.LEVEL_INCREASE.name, "badgeId", id.toString())
                .counter()
                ?.count(),
        ).isEqualTo(1.0)
    }
}
