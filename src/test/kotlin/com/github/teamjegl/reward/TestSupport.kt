package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper
import com.networknt.schema.JsonSchemaFactory
import com.networknt.schema.SpecVersion
import org.springframework.test.context.DynamicPropertyRegistry
import org.testcontainers.postgresql.PostgreSQLContainer
import java.io.File

object TestDatabase {
    // Every cached Spring context keeps its own pool on this one container, which exceeds the default 100 connections.
    private val postgres =
        PostgreSQLContainer("postgres:17.7-alpine")
            .apply { setCommand("postgres", "-c", "fsync=off", "-c", "max_connections=300") }
            .apply { start() }

    fun register(registry: DynamicPropertyRegistry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl)
        registry.add("spring.datasource.username", postgres::getUsername)
        registry.add("spring.datasource.password", postgres::getPassword)
        // Cached Spring test contexts share one Postgres container; bound each pool to avoid exhausting connections.
        registry.add("spring.datasource.hikari.maximum-pool-size") { 5 }
        registry.add("reward.kafka.enabled") { false }
        registry.add("reward.security.issuer", MockIssuer::issuer)
        registry.add("reward.security.jwk-set-uri", MockIssuer::jwks)
        registry.add("reward.security.debit-clients") { "test-client" }
        registry.add("reward.security.badge-verify-clients") { "test-verifier" }
    }
}

/** Validates real HTTP bodies against component schemas of the repository OpenAPI document. */
object OpenApiContract {
    private val document: JsonNode = YAMLMapper().readTree(File("contracts/openapi/reward-service.openapi.yaml"))
    private val json = ObjectMapper()
    private val factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)

    fun violations(
        schema: String,
        body: String,
    ): List<String> {
        val root = document.deepCopy<ObjectNode>()
        root.put("\$schema", "https://json-schema.org/draft/2020-12/schema")
        root.put("\$ref", "#/components/schemas/$schema")
        return factory.getSchema(root).validate(json.readTree(body)).map { it.message }
    }
}
