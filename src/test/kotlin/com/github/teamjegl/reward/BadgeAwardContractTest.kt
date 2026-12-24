package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.node.ObjectNode
import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.RewardResultEvent
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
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
    @Test
    fun `producer matches the notification consumer fixture`() {
        val json = RewardEventContract.json
        val fixture = json.readTree(File("contracts/events/examples/badge.award.granted.v1/valid-reward-producer.json"))
        val data = fixture.path("data")
        val grant =
            BadgeGrant(
                UUID.fromString(data.path("awardId").asText()),
                UUID.fromString(data.path("badgeId").asText()),
                UUID.fromString(data.path("userId").asText()),
                null,
                BadgeVisibility.PUBLIC,
                BadgeSourceType.ADMIN_GRANT,
                UUID.fromString(data.at("/source/id").asText()),
            )
        val store = mock(BadgeAwardStore::class.java)
        `when`(store.insert(grant)).thenReturn(BadgeAward(grant, 1, Instant.parse(fixture.path("time").asText())))
        val events = mutableListOf<RewardResultEvent>()
        GrantBadge(store, outbox = { events.add(it) }).grant(grant)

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
    fun `event sourced grants require valid causation before persistence`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
        val grant = BadgeGrant(id, id, id, "example-tier", BadgeVisibility.HIDDEN, BadgeSourceType.LEVEL_INCREASE, id)
        val store = mock(BadgeAwardStore::class.java)
        val service = GrantBadge(store, outbox = { error("Unexpected outbox append") })
        assertThrows<IllegalArgumentException> { service.grant(grant) }
        assertThrows<IllegalArgumentException> { service.grant(grant, UUID.randomUUID()) }
        verifyNoInteractions(store)
    }
}
