package com.github.teamjegl.reward

import com.github.teamjegl.reward.adapter.kafka.CompletionEventReader
import com.github.teamjegl.reward.adapter.kafka.InvalidCompletionEvent
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import tools.jackson.databind.json.JsonMapper

class CompletionEventTest {
    private val reader = CompletionEventReader(JsonMapper.builder().build())

    @Test
    fun `reads producer snapshot and combines grants of the same asset`() {
        val event = reader.read(completionRecord())!!
        assertThat(event.experience).isEqualTo(12)
        assertThat(event.points).isEqualTo(9)
    }

    @Test
    fun `reads distinct badge IDs from the completion snapshot`() {
        val badge = newId()
        val other = newId()
        val rewards =
            listOf(badge, other, badge).joinToString(",", "[", "]") {
                """{"kind":"BADGE","badgeId":"$it"}"""
            }

        assertThat(reader.read(completionRecord(rewards = rewards))!!.badgeIds).containsExactlyInAnyOrder(badge, other)
    }

    @Test
    fun `ignores unrelated event types`() {
        val record = completionRecord(transform = { it.replace(COMPLETED, "challenge.participation.joined.v1") })
        assertThat(reader.read(record)).isNull()
    }

    @Test
    fun `ignores unknown data fields reward fields and enum values`() {
        val record =
            completionRecord(
                rewards = """[{"kind":"POINT","amount":9,"future":true},
                    {"kind":"BADGE","badgeId":"${newId()}","amount":1},
                    {"kind":"FUTURE_KIND","amount":100}]""",
                transform = {
                    it.replace(""""progressMode":"MANUAL"""", """"progressMode":"FUTURE_MODE","future":{}""")
                },
            )
        val event = reader.read(record)!!
        assertThat(event.points).isEqualTo(9)
        assertThat(event.experience).isZero()
    }

    @Test
    fun `rejects mismatched key and invalid reward values`() {
        val records =
            listOf(
                completionRecord(key = newId().toString()),
                completionRecord(rewards = """[{"kind":"POINT","amount":-1}]"""),
                completionRecord(rewards = """[{"kind":"POINT","amount":2.5}]"""),
                completionRecord(rewards = """[{"kind":"BADGE","amount":1}]"""),
                completionRecord(rewards = """[{"kind":1,"amount":1}]"""),
                completionRecord(
                    rewards = """[{"kind":"POINT","amount":${Long.MAX_VALUE}},{"kind":"POINT","amount":1}]""",
                ),
                completionRecord(transform = { "$it {}" }),
                completionRecord(transform = { it.replace(""""progressMode":"MANUAL",""", "") }),
            )
        records.forEach { assertThatThrownBy { reader.read(it) }.isInstanceOf(InvalidCompletionEvent::class.java) }
    }
}

internal const val COMPLETED = "challenge.participation.completed.v1"

internal fun completionRecord(
    participationId: String = newId().toString(),
    userId: String = newId().toString(),
    completionId: String = newId().toString(),
    key: String = participationId,
    rewards: String =
        """[{"kind":"EXPERIENCE","amount":5},{"kind":"EXPERIENCE","amount":7},{"kind":"POINT","amount":9},
        {"kind":"BADGE","badgeId":"${newId()}"}]""",
    transform: (String) -> String = { it },
): ConsumerRecord<String, String> {
    val payload =
        """
        {"specversion":"1.0","id":"${newId()}","source":"/challenge-service","type":"$COMPLETED",
         "subject":"participation/$participationId","time":"2026-11-29T00:00:00Z","datacontenttype":"application/json",
         "dataschema":"urn:team-jegl:contracts:challenge-service:event:$COMPLETED","partitionkey":"$participationId",
         "data":{"participationId":"$participationId","challengeId":"${newId()}","challengeVersion":1,"userId":"$userId",
                 "completionId":"$completionId","completionSequence":1,"progressMode":"MANUAL",
                 "completedAt":"2026-11-29T00:00:00Z","rewards":$rewards}}
        """.trimIndent()
    return ConsumerRecord("challenge.participation.events", 0, 0, key, transform(payload)).apply {
        headers().add("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray())
    }
}
