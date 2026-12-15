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
            val titleEnvelope =
                checkNotNull(javaClass.getResourceAsStream("/schemas/cloudevent-envelope-1.5.0.schema.json"))
                    .use { json.readTree(it) }
            val envelopes = listOf(schema("cloudevent-envelope"), titleEnvelope)
            builder.schemaLoaders { loader ->
                loader.schemas(envelopes.associate { it.path("\$id").asText() to it.toString() })
            }
        }

    fun verify(
        record: ConsumerRecord<String, String>,
        type: String,
        aggregate: String,
        cause: String?,
        correlation: String?,
    ): JsonNode {
        val event = json.readTree(record.value())
        val eventSchema = schema(type)
        assertThat(record.topic()).isEqualTo(eventSchema.path("x-topic").asText())
        assertThat(factory.getSchema(eventSchema).validate(event)).isEmpty()
        val key = event.at(eventSchema.path("x-partition-key").asText()).asText()
        assertThat(event.path("type").asText()).isEqualTo(type)
        assertThat(event.path("subject").asText()).isEqualTo("$aggregate/$key")
        assertThat(event.path("partitionkey").asText()).isEqualTo(key)
        assertThat(record.key()).isEqualTo(key)
        assertThat(
            record
                .headers()
                .lastHeader("content-type")
                .value()
                .decodeToString(),
        ).isEqualTo("application/cloudevents+json")
        assertThat(event.path("causationid").asText(null)).isEqualTo(cause)
        assertThat(event.path("correlationid").asText(null)).isEqualTo(correlation)
        Instant.parse(event.path("time").asText())
        return event
    }

    fun verifyEnvelope110(event: JsonNode) {
        assertThat(factory.getSchema(schema("cloudevent-envelope-1.1.0")).validate(event)).isEmpty()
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
        RewardEventContract.verifyExamples("badge.award.granted.v1")
        RewardEventContract.verifyExamples("reward.experience.granted.v1")
        RewardEventContract.verifyExamples("reward.level.increased.v1")
    }
}
