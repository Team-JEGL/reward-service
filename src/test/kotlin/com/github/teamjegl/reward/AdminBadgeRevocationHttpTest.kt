package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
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
import java.util.UUID

/**
 * Administrator badge revocation over HTTP with the flag ON. A revocation answer and every error answer read the
 * same whatever the definition's condition visibility, launch state or the holder's display setting.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "spring.flyway.schemas=badge_revoke_http_test",
        "spring.datasource.hikari.schema=badge_revoke_http_test",
        "reward.badge.revocation.enabled=true",
    ],
)
class AdminBadgeRevocationHttpTest
    @Autowired
    constructor(
        private val grantBadge: GrantSystemBadge,
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()
        private var codes = 0

        @BeforeEach
        fun clear() {
            db.sql("TRUNCATE badge_award, badge_definition, outbox_event, admin_audit_record").update()
        }

        @Test
        fun `revocation answers the same shape for every kind of badge without definition attributes`() {
            val answers =
                cases().mapValues { (_, award) ->
                    val response = post(award, body(newId(), "OPERATOR_REVOKED", newId()))
                    assertThat(response.statusCode()).isEqualTo(200)
                    assertThat(response.headers().allValues("Cache-Control")).containsExactly("no-store")
                    assertThat(OpenApiContract.violations("BadgeRevocationResult", response.body())).isEmpty()
                    response.body()
                }
            answers.forEach { (name, body) ->
                val node = json.readTree(body)
                assertThat(node.properties().map { it.key })
                    .describedAs(name)
                    .containsExactly("awardId", "revocationId", "reasonCode", "revokedAt")
                assertThat(body).describedAs(name).doesNotContain(FAKE_CODE_PREFIX, "HIDDEN", "PUBLIC", "badgeId")
            }
            assertThat(
                db
                    .sql("SELECT count(*) FROM outbox_event WHERE payload LIKE '%badge.award.revoked.v1%'")
                    .query(Int::class.java)
                    .single(),
            ).isEqualTo(answers.size)
        }

        @Test
        fun `error answers are indistinguishable across kinds of badge`() {
            val cases = cases()
            val revocations = cases.mapValues { newId() }
            cases.forEach { (name, award) ->
                assertThat(post(award, body(revocations.getValue(name), "POLICY_VIOLATION", newId())).statusCode())
                    .isEqualTo(200)
            }
            val mismatches =
                cases.map { (name, award) ->
                    val response = post(award, body(revocations.getValue(name), "OPERATOR_REVOKED", newId()))
                    assertThat(response.statusCode()).describedAs(name).isEqualTo(422)
                    response.masked(award)
                }
            assertThat(mismatches.distinct()).hasSize(1)
            assertThat(json.readTree(mismatches.first().substringAfter(' '))["code"].asText())
                .isEqualTo("IDEMPOTENCY_KEY_MISMATCH")

            val unknown = newId()
            val missing = post(unknown, body(newId(), "OPERATOR_REVOKED", newId()))
            assertThat(missing.statusCode()).isEqualTo(404)
            assertThat(json.readTree(missing.body())["code"].asText()).isEqualTo("BADGE_AWARD_NOT_FOUND")

            val invalid =
                (cases + ("unknown" to unknown)).map { (_, award) ->
                    post(award, body(newId(), "DEFINITION_DEACTIVATED", newId())).masked(award)
                }
            assertThat(invalid.distinct()).hasSize(1)
            listOf(mismatches.first(), missing.masked(unknown), invalid.first()).forEach { body ->
                assertThat(body).doesNotContain(FAKE_CODE_PREFIX, "HIDDEN", "badgeId")
            }
        }

        @Test
        fun `revoking again with a new revocation ID returns the first result`() {
            val award = cases().getValue("public")
            val first = post(award, body(newId(), "POLICY_VIOLATION", newId()))
            val again = post(award, body(newId(), "OPERATOR_REVOKED", newId()))
            assertThat(again.statusCode()).isEqualTo(200)
            assertThat(again.body()).isEqualTo(first.body())
        }

        @Test
        fun `a request needs canonical UUIDv7 IDs, an administrator reason and every field`() {
            val award = cases().getValue("public")
            listOf(
                body(newId(), "SOMETHING_ELSE", newId()),
                body(newId(), "DEFINITION_DEACTIVATED", newId()),
                body(newId(), "OPERATOR_REVOKED", UUID.randomUUID()),
                body(UUID.randomUUID(), "OPERATOR_REVOKED", newId()),
                """{"revocationId":"${newId()}","reasonCode":"OPERATOR_REVOKED"}""",
                body(newId(), "OPERATOR_REVOKED", newId()).replace("}", ""","note":"x"}"""),
                body(newId(), "OPERATOR_REVOKED", newId()).replace("OPERATOR", "operator"),
            ).forEach { request ->
                val response = post(award, request)
                assertThat(response.statusCode()).describedAs(request).isEqualTo(400)
                assertThat(json.readTree(response.body()).path("code").asText())
                    .describedAs(response.body())
                    .isEqualTo("VALIDATION_FAILED")
            }
            val upper = post(award.toString().uppercase(), body(newId(), "OPERATOR_REVOKED", newId()))
            assertThat(upper.statusCode()).isEqualTo(400)
        }

        @Test
        fun `only an administrator user token with badge manage and MFA may revoke`() {
            val award = cases().getValue("public")
            val request = body(newId(), "OPERATOR_REVOKED", newId())
            assertThat(post(award, request, null).statusCode()).isEqualTo(401)

            val cases =
                mapOf(
                    "AUTH_INSUFFICIENT_SCOPE" to MockIssuer.token(newId().toString(), "reward:read", user = true),
                    "AUTH_MFA_REQUIRED" to
                        MockIssuer.token(
                            newId().toString(),
                            SCOPE,
                            user = true,
                            overrides = mapOf("amr" to listOf("pwd")),
                        ),
                    "AUTH_FORBIDDEN" to MockIssuer.token("test-client", SCOPE),
                )
            cases.forEach { (code, token) ->
                val response = post(award, request, token)
                assertThat(response.statusCode()).describedAs(code).isEqualTo(403)
                assertThat(json.readTree(response.body())["code"].asText()).isEqualTo(code)
            }
            val noAmr = MockIssuer.token(newId().toString(), SCOPE, user = true, overrides = mapOf("amr" to "mfa"))
            assertThat(post(award, request, noAmr).statusCode()).isIn(401, 403)
            assertThat(db.sql("SELECT count(*) FROM admin_audit_record").query(Int::class.java).single()).isZero()
        }

        /** Awards for every kind of definition, keyed by a neutral case name. */
        private fun cases(): Map<String, UUID> =
            mapOf(
                "public" to grant(define("PUBLIC", true), BadgeVisibility.PUBLIC),
                "condition-hidden" to grant(define("HIDDEN", true), BadgeVisibility.PUBLIC),
                "condition-hidden-unlaunched" to grant(define("HIDDEN", false), BadgeVisibility.PUBLIC),
                "holder-hidden" to grant(define("PUBLIC", true), BadgeVisibility.HIDDEN),
            )

        private fun define(
            conditionVisibility: String,
            launched: Boolean,
        ): UUID {
            val id = newId()
            db
                .sql(
                    """
                    INSERT INTO badge_definition (id, code, status, condition_visibility, launch_flag, names)
                    VALUES (:id, :code, 'ACTIVE', :visibility, :launched, '{"en-US":"Fake"}'::jsonb)
                    """.trimIndent(),
                ).param("id", id)
                .param("code", FAKE_CODE_PREFIX + codes++)
                .param("visibility", conditionVisibility)
                .param("launched", launched)
                .update()
            return id
        }

        private fun grant(
            badge: UUID,
            visibility: BadgeVisibility,
        ): UUID =
            checkNotNull(grantBadge.grant(SystemBadgeGrant(newId(), badge, newId(), null, visibility, newId())))
                .grant.awardId

        private fun body(
            revocationId: UUID,
            reason: String,
            evidenceId: UUID,
        ) = """{"revocationId":"$revocationId","reasonCode":"$reason","evidenceId":"$evidenceId"}"""

        /** Status and body with the caller's own award ID masked. */
        private fun HttpResponse<String>.masked(award: UUID): String {
            val body = body().replace(award.toString(), "{id}")
            return "${statusCode()} $body"
        }

        private fun post(
            award: UUID,
            body: String,
            token: String? = MockIssuer.token(ADMIN, SCOPE, user = true),
        ) = post(award.toString(), body, token)

        private fun post(
            award: String,
            body: String,
            token: String? = MockIssuer.token(ADMIN, SCOPE, user = true),
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1/admin/badge-awards/$award/revocations"))
                    .header("traceparent", TRACEPARENT)
                    .header("Content-Type", "application/json")
                    .timeout(Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.ofString(body))
            if (token != null) request.header("Authorization", "Bearer $token")
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private const val SCOPE = "badge:manage"
            private const val FAKE_CODE_PREFIX = "BQZ"
            private const val TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
            private val ADMIN = newId().toString()

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
