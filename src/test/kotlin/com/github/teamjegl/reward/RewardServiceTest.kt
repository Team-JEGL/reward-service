package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.RewardService
import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.Change
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.RewardFailure
import com.github.teamjegl.reward.domain.Source
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.postgresql.PostgreSQLContainer
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RewardServiceTest
    @Autowired
    constructor(
        private val rewards: RewardService,
        @LocalServerPort private val port: Int,
    ) {
        @Test
        fun `parallel retries create one ledger entry`() {
            val grant = mutation(Change.POINT_CREDIT, 10)
            val results = concurrently { rewards.apply(grant) }
            assertThat(results.distinct()).hasSize(1)
            assertThat(rewards.summary(grant.userId).pointBalance).isEqualTo(10)
            assertThat(rewards.page(grant.userId, Asset.POINT, null, 20).items).hasSize(1)
            assertThatThrownBy { rewards.apply(grant.copy(amount = 11)) }
                .isInstanceOf(RewardFailure::class.java)
                .hasMessage("IDEMPOTENCY_KEY_MISMATCH")
        }

        @Test
        fun `parallel spending preserves the ledger and XP`() {
            val userId = newId()
            rewards.apply(mutation(Change.XP_GRANT, 20).copy(userId = userId))
            rewards.apply(mutation(Change.POINT_CREDIT, 10).copy(userId = userId))
            val results =
                concurrently {
                    try {
                        rewards.apply(mutation(Change.POINT_DEBIT, 7).copy(userId = userId)).balanceAfter.toString()
                    } catch (failure: RewardFailure) {
                        failure.message
                    }
                }
            assertThat(results).containsExactlyInAnyOrder("3", "REWARD_POINT_INSUFFICIENT_BALANCE")
            assertThat(rewards.summary(userId).totalExperience).isEqualTo(20)
            assertThat(rewards.summary(userId).pointBalance).isEqualTo(3)
            val first = rewards.page(userId, Asset.POINT, null, 1)
            val second = rewards.page(userId, Asset.POINT, first.nextCursor, 1)
            assertThat(first.hasNext).isTrue()
            assertThat(second.hasNext).isFalse()
            assertThat(second.items).hasSize(1)
        }

        @Test
        fun `failed mutation leaves no key or entry behind`() {
            val debit = mutation(Change.POINT_DEBIT, 4)
            assertThatThrownBy { rewards.apply(debit) }.hasMessage("REWARD_POINT_INSUFFICIENT_BALANCE")
            assertThat(rewards.summary(debit.userId).pointBalance).isZero()
            rewards.apply(mutation(Change.POINT_ADJUSTMENT, 5).copy(userId = debit.userId))
            assertThat(rewards.apply(debit).balanceAfter).isEqualTo(1)
        }

        @Test
        fun `authenticated HTTP writes replay and stay isolated by asset and user`() {
            val user = newId().toString()
            val reader = MockIssuer.token(user, "reward:read", user = true)
            val service = MockIssuer.token("test-client", "reward:credit reward.point:debit")
            val admin = MockIssuer.token(newId().toString(), "reward:adjust", user = true)
            val reason = """{"type":"TEST","id":"${newId()}"}"""
            val credit = """{"userId":"$user","amount":10,"source":$reason}"""
            val debit = """{"userId":"$user","amount":4,"reason":$reason}"""
            val adjustment = """{"userId":"$user","asset":"EXPERIENCE","amount":-2,"reason":$reason}"""
            val key = newId().toString()
            val first = call("/point-credits", service, credit, key)
            assertThat(first.statusCode()).isEqualTo(201)
            assertThat(call("/point-credits", service, credit, key).body()).isEqualTo(first.body())
            val changedCredit = credit.replace("\"amount\":10", "\"amount\":11")
            assertThat(call("/point-credits", service, changedCredit, key).statusCode()).isEqualTo(422)
            assertThat(call("/experience-grants", service, credit).statusCode()).isEqualTo(201)
            assertThat(call("/point-debits", service, debit).statusCode()).isEqualTo(201)
            assertThat(call("/admin/reward-adjustments", admin, adjustment).statusCode()).isEqualTo(201)
            assertThat(call("/rewards/me", reader).body()).contains("\"totalExperience\":8", "\"pointBalance\":6")
            assertThat(call("/point-ledger-entries?limit=1", reader).body()).contains("\"hasNext\":true")
            assertThat(call("/experience-ledger-entries", reader).body()).contains("\"totalExperienceAfter\":8")
            val other = MockIssuer.token(newId().toString(), "reward:read", user = true)
            assertThat(call("/point-ledger-entries", other).body()).contains("\"items\":[]")
            val invalidCursor = call("/point-ledger-entries?cursor=invalid", reader)
            assertThat(invalidCursor.body()).contains("PAGINATION_CURSOR_INVALID")
            assertThat(call("/point-ledger-entries?limit=0", reader).statusCode()).isEqualTo(400)
            val excessiveDebit = debit.replace("\"amount\":4", "\"amount\":40")
            assertThat(call("/point-debits", service, excessiveDebit).statusCode()).isEqualTo(409)
            assertThat(call("/point-debits", service, "{}", key).statusCode()).isEqualTo(400)
        }

        @Test
        fun `JWT validation and authorization reject invalid credentials and permissions`() {
            val user = newId().toString()
            val now = Instant.now().epochSecond
            val invalidClaims =
                listOf(
                    mapOf("iss" to "https://other.invalid"),
                    mapOf("aud" to listOf("other")),
                    mapOf("aud" to "reward-service"),
                    mapOf("exp" to now - 100),
                    mapOf("iat" to now + 100),
                    mapOf("nbf" to now + 100),
                )
            for (claims in invalidClaims) {
                val response = call("/rewards/me", MockIssuer.token(user, "reward:read", true, claims))
                assertThat(response.statusCode()).isEqualTo(401)
            }
            val unknownKey = MockIssuer.token(user, "reward:read", true, kid = "unknown")
            assertThat(call("/rewards/me", unknownKey).statusCode()).isEqualTo(401)
            assertThat(call("/rewards/me", null).body()).contains("AUTH_UNAUTHENTICATED")
            val missingScope = MockIssuer.token(user, "other", true)
            assertThat(call("/rewards/me", missingScope).body()).contains("AUTH_INSUFFICIENT_SCOPE")
            assertThat(call("/rewards/me", MockIssuer.token("test-client", "reward:read")).statusCode()).isEqualTo(403)
            val unauthorized = MockIssuer.token("unknown-client", "reward.point:debit")
            assertThat(call("/point-debits", unauthorized, "{}").statusCode()).isEqualTo(403)
            val noMfa = MockIssuer.token(user, "reward:adjust", true, mapOf("amr" to listOf("pwd")))
            assertThat(call("/admin/reward-adjustments", noMfa, "{}").statusCode()).isEqualTo(403)
        }

        private fun call(
            path: String,
            token: String?,
            body: String? = null,
            key: String = newId().toString(),
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI.create("http://127.0.0.1:$port/api/v1$path"))
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            if (body != null) {
                request
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", key)
                    .POST(HttpRequest.BodyPublishers.ofString(body))
            }
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        private fun mutation(
            change: Change,
            amount: Long,
        ) = Mutation(newId(), "test-client", newId(), change, amount, Source("TEST", newId()))

        private fun <T> concurrently(action: () -> T): List<T> {
            val start = CountDownLatch(1)
            return Executors.newFixedThreadPool(2).use { workers ->
                List(2) {
                    workers.submit<T> {
                        check(start.await(5, TimeUnit.SECONDS))
                        action()
                    }
                }.also { start.countDown() }.map { it.get(15, TimeUnit.SECONDS) }
            }
        }

        companion object {
            private val client = HttpClient.newHttpClient()
            private val postgres = PostgreSQLContainer("postgres:17.7-alpine").apply { start() }

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) {
                registry.add("spring.datasource.url", postgres::getJdbcUrl)
                registry.add("spring.datasource.username", postgres::getUsername)
                registry.add("spring.datasource.password", postgres::getPassword)
                registry.add("reward.security.issuer", MockIssuer::issuer)
                registry.add("reward.security.jwk-set-uri", MockIssuer::jwks)
                registry.add("reward.security.credit-clients") { "test-client" }
                registry.add("reward.security.debit-clients") { "test-client" }
                registry.add("reward.security.adjustment-roles") { "TEST_OPERATOR" }
            }
        }
    }
