package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.Base64
import java.util.UUID

/**
 * A revoked award is shown as revoked to its owner only (D-V41-59). Nothing another user or an anonymous viewer can
 * read changes when an award of any kind of definition is revoked.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "spring.flyway.schemas=revoked_collection_test",
        "spring.datasource.hikari.schema=revoked_collection_test",
        "reward.badge.revocation.enabled=true",
        "reward.title.revocation.enabled=true",
    ],
)
class RevokedCollectionTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()

        @BeforeEach
        fun clear() {
            db
                .sql(
                    "TRUNCATE badge_award, badge_definition, title_award, title_definition, outbox_event, " +
                        "admin_audit_record",
                ).update()
        }

        @ParameterizedTest
        @ValueSource(strings = ["badge", "title"])
        fun `the owner sees each revoked award as revoked in place`(kind: String) {
            val owner = newId()
            val awards = definitions(kind).map { award(kind, it, owner) }.sortedBy(UUID::toString)
            val page = if (kind == "badge") "OwnedBadgePage" else "OwnedTitlePage"
            val before = get("/${kind}s/me", token(owner)).body()
            assertThat(OpenApiContract.violations(page, before)).isEmpty()
            assertThat(json.readTree(before)["items"].map { it["revokedAt"].isNull }).containsOnly(true)

            val revokedAt = awards.dropLast(1).map { revoke(kind, it) }

            val after = get("/${kind}s/me", token(owner)).body()
            assertThat(OpenApiContract.violations(page, after)).isEmpty()
            val items = json.readTree(after)["items"]
            assertThat(items.map { it["awardId"].asText() }).containsExactlyElementsOf(awards.map(UUID::toString))
            assertThat(items.map { it["revokedAt"].takeUnless(JsonNode::isNull)?.asText() })
                .containsExactlyElementsOf(revokedAt + null)
            assertThat(after).doesNotContain("POLICY_VIOLATION", "reasonCode", "evidence", "revocationId", "code")

            val second = get("/${kind}s/me?limit=1&cursor=${cursor(awards[0])}", token(owner))
            assertThat(json.readTree(second.body())["items"].map { it["awardId"].asText() })
                .containsExactly(awards[1].toString())
        }

        @ParameterizedTest
        @ValueSource(strings = ["badge", "title"])
        fun `nobody but the owner can tell that an award was revoked or existed`(kind: String) {
            val definitions = definitions(kind)
            val owner = newId()
            val other = newId()
            award(kind, definitions.first(), other)
            val before = visibleToOthers(kind, other, definitions)
            val awards = definitions.map { award(kind, it, owner) }
            assertThat(visibleToOthers(kind, other, definitions)).isEqualTo(before)

            awards.forEach { revoke(kind, it) }

            assertThat(visibleToOthers(kind, other, definitions)).isEqualTo(before)
            // Another user's cursor at a revoked award answers exactly as one at an unknown award.
            val unknown = get("/${kind}s/me?cursor=${cursor(newId())}", token(other))
            assertThat(unknown.statusCode()).isEqualTo(400)
            awards.forEach {
                assertThat(get("/${kind}s/me?cursor=${cursor(it)}", token(other)).masked()).isEqualTo(unknown.masked())
            }
        }

        /** Every answer an anonymous viewer, another user or a verifying service can read. */
        private fun visibleToOthers(
            kind: String,
            other: UUID,
            definitions: List<UUID>,
        ): List<String> {
            val reads =
                listOf(null, token(other)).flatMap { token ->
                    listOf(get("/${kind}s", token), get("/${kind}s?limit=1", token)) +
                        definitions.map { get("/${kind}s?cursor=${cursor(it)}", token) }
                } + get("/${kind}s/me", token(other))
            val service = MockIssuer.token("test-verifier", "reward.badge:verify")
            val eligibility = definitions.map { get("/internal/badge-reward-eligibility/$it", service) }
            return (reads + eligibility).map { it.masked() }
        }

        private fun HttpResponse<String>.masked() = "${statusCode()} ${body()}"

        /** One listed definition and the kinds that must stay unknown to others. */
        private fun definitions(kind: String): List<UUID> =
            listOf("PUBLIC" to true, "HIDDEN" to true, "HIDDEN" to false, "PUBLIC" to false)
                .map { (visibility, launched) ->
                    val id = newId()
                    val style = if (kind == "title") listOf(", text_style_key", ", 'ink'") else listOf("", "")
                    db
                        .sql(
                            """
                            INSERT INTO ${kind}_definition
                                (id, status, condition_visibility, launch_flag, names${style[0]})
                            VALUES (:id, 'ACTIVE', :visibility, :launched, '{"en-US":"Fake"}'::jsonb${style[1]})
                            """.trimIndent(),
                        ).param("id", id)
                        .param("visibility", visibility)
                        .param("launched", launched)
                        .update()
                    id
                }

        private fun award(
            kind: String,
            definition: UUID,
            user: UUID,
        ): UUID {
            val id = newId()
            val sql =
                if (kind == "badge") {
                    """
                    INSERT INTO badge_award (id, badge_id, user_id, visibility, source_type, source_id,
                        award_sequence, granted_at)
                    VALUES (:id, :definition, :user, 'PUBLIC', 'ADMIN_GRANT', :source, 1, now())
                    """
                } else {
                    """
                    INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                    VALUES (:id, :definition, :user, :source, now())
                    """
                }
            db
                .sql(sql.trimIndent())
                .param("id", id)
                .param("definition", definition)
                .param("user", user)
                .param("source", newId())
                .update()
            return id
        }

        /** Revokes through the administrator API and returns the revocation time. */
        private fun revoke(
            kind: String,
            award: UUID,
        ): String {
            val ids = """"revocationId":"${newId()}","evidenceId":"${newId()}""""
            val body = """{"reasonCode":"POLICY_VIOLATION",$ids}"""
            val request =
                request("/admin/$kind-awards/$award/revocations", token(newId(), "badge:manage"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
            val response = http.send(request.build(), HttpResponse.BodyHandlers.ofString())
            assertThat(response.statusCode()).isEqualTo(200)
            return json.readTree(response.body())["revokedAt"].asText()
        }

        private fun token(
            user: UUID,
            scope: String = "reward:read",
        ) = MockIssuer.token(user.toString(), scope, user = true)

        private fun cursor(id: UUID): String {
            val bytes = id.toString().toByteArray()
            return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
        }

        private fun get(
            path: String,
            token: String?,
        ): HttpResponse<String> = http.send(request(path, token).build(), HttpResponse.BodyHandlers.ofString())

        private fun request(
            path: String,
            token: String?,
        ): HttpRequest.Builder {
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1$path"))
                    .header("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            return request
        }

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
