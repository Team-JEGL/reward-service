package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.networknt.schema.JsonSchemaFactory
import com.networknt.schema.SpecVersion
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.io.File
import java.time.Instant

internal object RewardEventContract {
    val json = ObjectMapper()
    private val factory =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012) { builder ->
            val envelope = schema("cloudevent-envelope")
            builder.schemaLoaders { it.schemas(mapOf(envelope.path("\$id").asText() to envelope.toString())) }
        }

    fun verify(
        record: ConsumerRecord<String, String>,
        type: String,
        aggregate: String,
        cause: String,
        correlation: String,
    ): JsonNode {
        val event = json.readTree(record.value())
        val eventSchema = schema(type)
        assertThat(record.topic()).isEqualTo(eventSchema.path("x-topic").asText())
        assertThat(factory.getSchema(eventSchema).validate(event)).isEmpty()
        val data = event.path("data")
        val user = data.path("userId").asText()
        assertThat(event.path("type").asText()).isEqualTo(type)
        assertThat(event.path("subject").asText()).isEqualTo("$aggregate/$user")
        assertThat(event.path("partitionkey").asText()).isEqualTo(user)
        assertThat(record.key()).isEqualTo(user)
        assertThat(
            record
                .headers()
                .lastHeader("content-type")
                .value()
                .decodeToString(),
        ).isEqualTo("application/cloudevents+json")
        assertThat(event.path("causationid").asText()).isEqualTo(cause)
        assertThat(event.path("correlationid").asText()).isEqualTo(correlation)
        Instant.parse(event.path("time").asText())
        return event
    }

    fun verifyExamples(type: String) {
        val validator = factory.getSchema(schema(type))
        val examples = File("contracts/events/examples/$type").listFiles().orEmpty()
        assertThat(examples.map { it.name }).contains("valid-basic.json")
        examples.forEach { example ->
            assertThat(validator.validate(json.readTree(example)).isEmpty())
                .describedAs(example.name)
                .isEqualTo(example.name.startsWith("valid-"))
        }
    }

    private fun schema(name: String): JsonNode = json.readTree(File("contracts/events/schemas/$name.schema.json"))
}

class RewardEventContractTest {
    @Test
    fun `draft examples match their declared validity`() {
        RewardEventContract.verifyExamples("reward.experience.granted.v1")
        RewardEventContract.verifyExamples("reward.level.increased.v1")
    }
}
