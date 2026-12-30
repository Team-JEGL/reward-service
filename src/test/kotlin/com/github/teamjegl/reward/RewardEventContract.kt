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
            val promoted =
                listOf("1.5.0", "1.6.0").map { version ->
                    checkNotNull(javaClass.getResourceAsStream("/schemas/cloudevent-envelope-$version.schema.json"))
                        .use { json.readTree(it) }
                }
            val envelopes = listOf(schema("cloudevent-envelope")) + promoted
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
        val schema = schema(type)
        val validator = factory.getSchema(schema)
        val examples = File("contracts/events/examples/$type").listFiles().orEmpty()
        assertThat(examples.map { it.name }).anyMatch { it.startsWith("valid-") }
        examples.forEach { example ->
            val event = json.readTree(example)
            assertThat(validator.validate(event).isEmpty() && fieldsAgree(schema, event))
                .describedAs(example.name)
                .isEqualTo(example.name.startsWith("valid-"))
        }
    }

    /** Rules a JSON schema cannot express: the partition key and time repeat the declared data fields. */
    fun fieldsAgree(
        schema: JsonNode,
        event: JsonNode,
    ): Boolean {
        val time = schema.path("x-event-time")
        return event.path("partitionkey") == event.at(schema.path("x-partition-key").asText()) &&
            (time.isMissingNode || event.path("time") == event.at(time.asText()))
    }

    /** Uses the repository copy when one exists, otherwise the promoted schema from the common-contracts JAR. */
    fun schema(name: String): JsonNode {
        val copy = File("contracts/events/schemas/$name.schema.json")
        if (copy.exists()) return json.readTree(copy)
        return checkNotNull(javaClass.getResourceAsStream("/schemas/events/$name.schema.json")) { name }
            .use { json.readTree(it) }
    }

    fun validate(
        type: String,
        event: JsonNode,
    ) = factory.getSchema(schema(type)).validate(event)
}

class RewardEventContractTest {
    @Test
    fun `draft examples match their declared validity`() {
        RewardEventContract.verifyExamples("badge.award.granted.v1")
        RewardEventContract.verifyExamples("badge.award.definition-exposure-changed.v1")
        RewardEventContract.verifyExamples("title.award.granted.v1")
        RewardEventContract.verifyExamples("title.award.definition-exposure-changed.v1")
        RewardEventContract.verifyExamples("reward.experience.granted.v1")
        RewardEventContract.verifyExamples("reward.level.increased.v1")
    }

    @Test
    fun `revoked schema comes from common contracts and shares the granted topic and key`() {
        assertThat(File("contracts/events/schemas/title.award.revoked.v1.schema.json")).doesNotExist()
        val granted = RewardEventContract.schema("title.award.granted.v1")
        val revoked = RewardEventContract.schema("title.award.revoked.v1")
        assertThat(revoked.path("\$id").asText())
            .isEqualTo("urn:team-jegl:contracts:reward-service:event:title.award.revoked.v1")
        assertThat(revoked.at("/allOf/0/\$ref").asText())
            .isEqualTo("urn:team-jegl:contracts:platform-common:schema:cloudevent-envelope:1.5.0")
        for (field in listOf("x-topic", "x-partition-key", "x-producer")) {
            assertThat(revoked.path(field)).describedAs(field).isEqualTo(granted.path(field))
        }
        assertThat(revoked.at("/properties/data/properties/version/const").asInt()).isEqualTo(2)
        assertThat(granted.at("/properties/data/properties/version/const").asInt()).isEqualTo(1)
    }

    @Test
    fun `badge revoked schema comes from common contracts 1_7_0 and shares the granted topic and key`() {
        assertThat(File("contracts/events/schemas/badge.award.revoked.v1.schema.json")).doesNotExist()
        val granted = RewardEventContract.schema("badge.award.granted.v1")
        val revoked = RewardEventContract.schema("badge.award.revoked.v1")
        assertThat(revoked.path("\$id").asText())
            .isEqualTo("urn:team-jegl:contracts:badge-service:event:badge.award.revoked.v1")
        assertThat(revoked.at("/allOf/0/\$ref").asText())
            .isEqualTo("urn:team-jegl:contracts:platform-common:schema:cloudevent-envelope:1.6.0")
        assertThat(revoked.path("x-topic")).isEqualTo(granted.path("x-topic"))
        assertThat(revoked.path("x-partition-key")).isEqualTo(granted.path("x-partition-key"))
        assertThat(revoked.at("/properties/source/const").asText()).isEqualTo("/badge-service")
        assertThat(revoked.at("/properties/data/properties/version/const").asInt()).isEqualTo(2)
        assertThat(revoked.at("/properties/data/additionalProperties").asBoolean(true)).isFalse()
    }
}
