package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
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
import java.time.Instant
import java.util.UUID

/**
 * The service-only badge reward eligibility check (D-V41-106) answers true only for an ACTIVE, PUBLIC and launched
 * definition. Every other definition answers exactly like an unknown ID, and only the allowed service may ask.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BadgeRewardEligibilityTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()
        private val created = mutableListOf<UUID>()

        data class Exposure(
            val status: Int,
            val headers: Map<String, List<String>>,
            val body: String,
        )

        @AfterEach
        fun cleanUp() {
            if (created.isNotEmpty()) {
                db.sql("DELETE FROM badge_definition WHERE id IN (:ids)").param("ids", created).update()
            }
        }

        @Test
        fun `an active public launched badge is eligible without revealing its code`() {
            val id = define("ACTIVE", "PUBLIC", true)
            val response = get(id.toString())

            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(response.headers().allValues("Cache-Control")).containsExactly("no-store")
            assertThat(OpenApiContract.violations("BadgeRewardEligibility", response.body())).isEmpty()
            val body = json.readTree(response.body())
            assertThat(body.properties().map { it.key }).containsExactly("badgeId", "eligible")
            assertThat(body["badgeId"].asText()).isEqualTo(id.toString())
            assertThat(body["eligible"].asBoolean()).isTrue()
            assertThat(response.body()).doesNotContain(FAKE_CODE_PREFIX)

            val upper = get(id.toString().uppercase())
            assertThat(upper.body()).isEqualTo(response.body())
        }

        @Test
        fun `hidden, inactive, unlaunched and unknown badges are indistinguishable`() {
            val unknown = newId()
            val cases =
                notEligible.mapValues { (_, state) -> define(state.first, state.second, state.third) } +
                    ("unknown" to unknown)
            val expected = get(unknown.toString()).exposure(unknown)

            assertThat(expected.status).isEqualTo(200)
            assertThat(expected.headers["cache-control"]).containsExactly("no-store")
            assertThat(OpenApiContract.violations("BadgeRewardEligibility", expected.body)).isEmpty()
            assertThat(json.readTree(expected.body)["eligible"].asBoolean()).isFalse()
            cases.forEach { (name, id) ->
                val response = get(id.toString())
                assertThat(response.exposure(id)).describedAs(name).isEqualTo(expected)
                assertThat(response.body()).describedAs(name).doesNotContain(FAKE_CODE_PREFIX)
            }
        }

        @Test
        fun `unusable badges show no response time tendency`() {
            val cases =
                notEligible.mapValues { (_, state) -> define(state.first, state.second, state.third) } +
                    ("unknown" to newId())
            repeat(WARM_UP) { cases.values.forEach { get(it.toString()) } }
            val samples = cases.keys.associateWith { mutableListOf<Long>() }
            val entries = cases.entries.toList()
            repeat(SAMPLES) { round ->
                for (offset in entries.indices) {
                    val (name, id) = entries[(round + offset) % entries.size]
                    val start = System.nanoTime()
                    get(id.toString())
                    samples.getValue(name).add(System.nanoTime() - start)
                }
            }
            val medians = samples.mapValues { (_, values) -> values.sorted()[values.size / 2] }
            val spread = medians.values.max() - medians.values.min()
            assertThat(Duration.ofNanos(spread)).describedAs(medians.toString()).isLessThan(TIMING_TOLERANCE)
        }

        @Test
        fun `a malformed badge ID is a validation failure`() {
            listOf("not-a-uuid", "1-1-1-1-1", "${newId()}0").forEach {
                val response = get(it)
                assertThat(response.statusCode()).describedAs(it).isEqualTo(400)
                assertThat(json.readTree(response.body())["code"].asText()).isEqualTo("VALIDATION_FAILED")
            }
        }

        @Test
        fun `only the allowed service with the verify scope may ask`() {
            val id = define("ACTIVE", "PUBLIC", true).toString()
            val now = Instant.now().epochSecond

            assertThat(get(id, null).statusCode()).isEqualTo(401)
            assertThat(get(id, "not-a-jwt").statusCode()).isEqualTo(401)
            listOf(
                mapOf("aud" to listOf("other-service")),
                mapOf("aud" to "other-service"),
                mapOf("exp" to now - 100),
                mapOf("iss" to "https://other.invalid"),
            ).forEach { claims ->
                val response = get(id, MockIssuer.token(VERIFIER, SCOPE, overrides = claims))
                assertThat(response.statusCode()).describedAs(claims.toString()).isEqualTo(401)
                assertThat(response.body()).doesNotContain("eligible")
            }
            val forbidden =
                listOf(
                    MockIssuer.token(VERIFIER, "reward:read"),
                    MockIssuer.token("test-client", "reward.point:debit"),
                    MockIssuer.token("test-client", SCOPE),
                    MockIssuer.token("unknown-client", SCOPE),
                    MockIssuer.token(VERIFIER, SCOPE, overrides = mapOf("client_id" to "other")),
                    MockIssuer.token(newId().toString(), SCOPE, user = true),
                    MockIssuer.token(VERIFIER, SCOPE, overrides = mapOf("roles" to listOf("TEST_OPERATOR"))),
                )
            forbidden.forEach { token ->
                val response = get(id, token)
                assertThat(response.statusCode()).isEqualTo(403)
                assertThat(response.body()).doesNotContain("eligible")
            }
            assertThat(get(id, MockIssuer.token(VERIFIER, "reward:read")).body()).contains("AUTH_INSUFFICIENT_SCOPE")
            val single = MockIssuer.token(VERIFIER, SCOPE, overrides = mapOf("aud" to "reward-service"))
            assertThat(get(id, single).statusCode()).isEqualTo(200)
        }

        private fun define(
            status: String,
            visibility: String,
            launched: Boolean,
        ): UUID {
            val id = newId()
            db
                .sql(
                    """
                    INSERT INTO badge_definition (id, code, status, condition_visibility, launch_flag, names)
                    VALUES (:id, :code, :status, :visibility, :launched, '{"en-US":"Fake"}'::jsonb)
                    """.trimIndent(),
                ).param("id", id)
                .param("code", FAKE_CODE_PREFIX + created.size)
                .param("status", status)
                .param("visibility", visibility)
                .param("launched", launched)
                .update()
            created.add(id)
            return id
        }

        /** Status, headers other than Date, and body with the caller's own [id] masked. */
        private fun HttpResponse<String>.exposure(id: UUID): Exposure =
            Exposure(
                statusCode(),
                headers().map().filterKeys { !it.equals("date", ignoreCase = true) },
                body().replace(id.toString(), "{id}"),
            )

        private fun get(
            badgeId: String,
            token: String? = MockIssuer.token(VERIFIER, SCOPE),
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1/internal/badge-reward-eligibility/$badgeId"))
                    .header("traceparent", TRACEPARENT)
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private const val VERIFIER = "test-verifier"
            private const val SCOPE = "reward.badge:verify"
            private const val FAKE_CODE_PREFIX = "BXX"
            private const val TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
            private const val WARM_UP = 10
            private const val SAMPLES = 40
            private val TIMING_TOLERANCE = Duration.ofMillis(15)

            /** Every non-eligible definition state: status, condition visibility, launch flag. */
            private val notEligible =
                mapOf(
                    "hidden" to Triple("ACTIVE", "HIDDEN", true),
                    "inactive" to Triple("INACTIVE", "PUBLIC", true),
                    "unlaunched" to Triple("ACTIVE", "PUBLIC", false),
                    "hidden-unlaunched" to Triple("ACTIVE", "HIDDEN", false),
                    "inactive-hidden-unlaunched" to Triple("INACTIVE", "HIDDEN", false),
                )

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
