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
import org.springframework.dao.DataAccessException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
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
        private val db: JdbcClient,
        private val transactions: TransactionTemplate,
        @LocalServerPort private val port: Int,
    ) {
        @Test
        fun `committed retries create one ledger entry`() {
            val grant = mutation(Change.POINT_CREDIT, 10)
            assertThat(rewards.apply(grant)).isEqualTo(rewards.apply(grant))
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
            rewards.apply(mutation(Change.POINT_CREDIT, 5).copy(userId = debit.userId))
            assertThat(rewards.apply(debit).balanceAfter).isEqualTo(1)
        }

        @Test
        fun `authenticated debit replays and leaves XP and other users untouched`() {
            val user = newId()
            rewards.apply(mutation(Change.XP_GRANT, 10).copy(userId = user))
            rewards.apply(mutation(Change.POINT_CREDIT, 10).copy(userId = user))
            val reader = MockIssuer.token(user.toString(), "reward:read", user = true)
            val service = MockIssuer.token("test-client", "reward.point:debit")
            val debit = debitBody(user.toString(), newId().toString())
            val key = newId().toString()
            val first = call("/point-debits", service, debit, key)
            assertThat(first.statusCode()).isEqualTo(201)
            assertThat(first.body()).contains("\"amount\":4", "\"direction\":\"DEBIT\"")
            assertThat(call("/point-debits", service, debit, key).body()).isEqualTo(first.body())
            val changed = debit.replace("\"amount\":4", "\"amount\":5")
            assertThat(call("/point-debits", service, changed, key).statusCode()).isEqualTo(422)
            assertThat(call("/rewards/me", reader).body()).contains("\"totalExperience\":10", "\"pointBalance\":6")
            assertThat(call("/point-ledger-entries?limit=1", reader).body()).contains("\"hasNext\":true")
            assertThat(call("/experience-ledger-entries", reader).body()).contains("\"totalExperienceAfter\":10")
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
        fun `in progress debit key returns conflict before replay after commit`() {
            val debit = mutation(Change.POINT_DEBIT, 4)
            rewards.apply(mutation(Change.POINT_CREDIT, 10).copy(userId = debit.userId))
            val service = MockIssuer.token("test-client", "reward.point:debit")
            val body = debitBody(debit.userId.toString(), debit.source.id.toString())
            val key = debit.key.toString()
            val locked = CountDownLatch(1)
            val release = CountDownLatch(1)
            Executors.newSingleThreadExecutor().use { worker ->
                val first =
                    worker.submit {
                        transactions.executeWithoutResult {
                            rewards.apply(debit)
                            locked.countDown()
                            check(release.await(15, TimeUnit.SECONDS))
                        }
                    }
                try {
                    check(locked.await(5, TimeUnit.SECONDS))
                    val conflict = call("/point-debits", service, body, key)
                    assertThat(conflict.statusCode()).isEqualTo(409)
                    assertThat(conflict.body()).contains("IDEMPOTENCY_REQUEST_IN_PROGRESS")
                } finally {
                    release.countDown()
                }
                first.get(5, TimeUnit.SECONDS)
            }
            assertThat(call("/point-debits", service, body, key).statusCode()).isEqualTo(201)
            assertThat(rewards.summary(debit.userId).pointBalance).isEqualTo(6)
            assertThat(rewards.page(debit.userId, Asset.POINT, null, 20).items).hasSize(2)
        }

        @Test
        fun `nonpositive amounts and overflow cannot change accounts or ledger`() {
            val grant = mutation(Change.XP_GRANT, Long.MAX_VALUE)
            rewards.apply(grant)
            for (change in Change.entries) {
                assertThatThrownBy { mutation(change, -1) }.hasMessage("VALIDATION_FAILED")
                assertThatThrownBy { mutation(change, 0) }.hasMessage("VALIDATION_FAILED")
            }
            val overflow = mutation(Change.XP_GRANT, 1).copy(userId = grant.userId)
            assertThatThrownBy { rewards.apply(overflow) }.hasMessage("REWARD_BALANCE_OVERFLOW")
            assertThat(rewards.summary(grant.userId).totalExperience).isEqualTo(Long.MAX_VALUE)
            assertThat(rewards.page(grant.userId, Asset.EXPERIENCE, null, 20).items).hasSize(1)
        }

        @Test
        fun `removed writes are denied and configured level policy drives summary levels`() {
            val token = MockIssuer.token("test-client", "reward.point:debit")
            for (path in listOf("/experience-grants", "/point-credits", "/admin/reward-adjustments")) {
                assertThat(call(path, token, "{}").statusCode()).isEqualTo(403)
            }
            val policy = call("/level-policy", null)
            assertThat(policy.statusCode()).isEqualTo(200)
            assertThat(policy.body()).contains(
                "\"version\":1",
                "\"maxLevel\":3",
                "\"level\":1,\"requiredTotalExperience\":0",
                "\"level\":3,\"requiredTotalExperience\":300",
            )
            val fresh = newId()
            assertThat(summaryOf(fresh.toString())).contains("\"level\":1", "\"nextLevelRequiredTotalExperience\":100")
            rewards.apply(mutation(Change.XP_GRANT, 110).copy(userId = fresh))
            assertThat(summaryOf(fresh.toString())).contains(
                "\"totalExperience\":110",
                "\"level\":2",
                "\"levelPolicyVersion\":1",
                "\"nextLevelRequiredTotalExperience\":300",
                "\"pointBalance\":0",
            )
            rewards.apply(mutation(Change.XP_GRANT, 500).copy(userId = fresh))
            assertThat(summaryOf(fresh.toString())).contains("\"level\":3", "\"nextLevelRequiredTotalExperience\":null")
        }

        @Test
        fun `configured HTTP summary matches the level schema only`() {
            val summary = summaryOf(newId().toString())
            assertThat(OpenApiContract.violations("RewardSummary", summary)).isEmpty()
            assertThat(OpenApiContract.violations("RewardSummaryWithLevel", summary)).isEmpty()
            assertThat(OpenApiContract.violations("RewardSummaryLevelPolicyUnconfigured", summary)).isNotEmpty()
        }

        @Test
        fun `ledger insert failure after balance update rolls back and the same key can retry`() {
            val credit = mutation(Change.POINT_CREDIT, 10)
            rewards.apply(credit)
            val debit = mutation(Change.POINT_DEBIT, 4).copy(userId = credit.userId)
            db
                .sql(
                    """
                    CREATE FUNCTION reward_test_fail_insert() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.request_key = '${debit.key}' AND EXISTS (
                            SELECT 1 FROM reward_account
                            WHERE user_id = NEW.user_id AND asset = NEW.asset AND balance = NEW.balance_after
                        ) THEN
                            RAISE EXCEPTION 'injected ledger failure after balance update';
                        END IF;
                        RETURN NEW;
                    END $$
                    """.trimIndent(),
                ).update()
            db
                .sql(
                    """
                    CREATE TRIGGER reward_test_fail_insert BEFORE INSERT ON reward_ledger_entry
                    FOR EACH ROW EXECUTE FUNCTION reward_test_fail_insert()
                    """.trimIndent(),
                ).update()
            try {
                assertThatThrownBy { rewards.apply(debit) }
                    .isInstanceOf(DataAccessException::class.java)
                    .hasStackTraceContaining("injected ledger failure after balance update")
            } finally {
                db.sql("DROP TRIGGER reward_test_fail_insert ON reward_ledger_entry").update()
                db.sql("DROP FUNCTION reward_test_fail_insert()").update()
            }
            assertThat(rewards.summary(credit.userId).pointBalance).isEqualTo(10)
            assertThat(rewards.page(credit.userId, Asset.POINT, null, 20).items).hasSize(1)
            val retried = rewards.apply(debit)
            assertThat(retried.balanceAfter).isEqualTo(6)
            assertThat(rewards.apply(debit)).isEqualTo(retried)
            assertThat(rewards.summary(credit.userId).pointBalance).isEqualTo(6)
            assertThat(rewards.page(credit.userId, Asset.POINT, null, 20).items).hasSize(2)
        }

        private fun summaryOf(user: String): String {
            val response = call("/rewards/me", MockIssuer.token(user, "reward:read", user = true))
            assertThat(response.statusCode()).isEqualTo(200)
            return response.body()
        }

        @Test
        fun `JWT validation and authorization reject invalid credentials and permissions`() {
            val user = newId().toString()
            val now = Instant.now().epochSecond
            val invalidClaims =
                listOf(
                    mapOf("iss" to "https://other.invalid"),
                    mapOf("aud" to listOf("other")),
                    mapOf("aud" to "other"),
                    mapOf("exp" to now - 100),
                    mapOf("iat" to now + 100),
                    mapOf("nbf" to now + 100),
                )
            for (claims in invalidClaims) {
                val response = call("/rewards/me", MockIssuer.token(user, "reward:read", true, claims))
                assertThat(response.statusCode()).isEqualTo(401)
            }
            val singleAudience = MockIssuer.token(user, "reward:read", true, mapOf("aud" to "reward-service"))
            assertThat(call("/rewards/me", singleAudience).statusCode()).isEqualTo(200)
            val listedAudience = MockIssuer.token(user, "reward:read", true)
            assertThat(call("/rewards/me", listedAudience).statusCode()).isEqualTo(200)
            val unknownKey = MockIssuer.token(user, "reward:read", true, kid = "unknown")
            assertThat(call("/rewards/me", unknownKey).statusCode()).isEqualTo(401)
            assertThat(call("/rewards/me", null).body()).contains("AUTH_UNAUTHENTICATED")
            val missingScope = MockIssuer.token(user, "other", true)
            assertThat(call("/rewards/me", missingScope).body()).contains("AUTH_INSUFFICIENT_SCOPE")
            assertThat(call("/rewards/me", MockIssuer.token("test-client", "reward:read")).statusCode()).isEqualTo(403)
            val unauthorized = MockIssuer.token("unknown-client", "reward.point:debit")
            assertThat(call("/point-debits", unauthorized, "{}").statusCode()).isEqualTo(403)
        }

        @Test
        fun `debit requires matching service identity and registered scope`() {
            val user = MockIssuer.token(newId().toString(), "reward.point:debit", user = true)
            val wrongClient = mapOf("client_id" to "other")
            val mismatched = MockIssuer.token("test-client", "reward.point:debit", overrides = wrongClient)
            val missingScope = MockIssuer.token("test-client", "reward:read")
            assertThat(call("/point-debits", user, "{}").statusCode()).isEqualTo(403)
            assertThat(call("/point-debits", mismatched, "{}").statusCode()).isEqualTo(403)
            assertThat(call("/point-debits", missingScope, "{}").body()).contains("AUTH_INSUFFICIENT_SCOPE")
        }

        private fun debitBody(
            userId: String,
            sourceId: String,
        ) = """{"userId":"$userId","amount":4,"reason":{"type":"TEST","id":"$sourceId"}}"""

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

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) {
                TestDatabase.register(registry)
                // Test fixture only; the real table is undecided (D-B05).
                registry.add("reward.level-policy.version") { 1 }
                listOf(0, 100, 300).forEachIndexed { index, required ->
                    registry.add("reward.level-policy.levels[$index].level") { index + 1 }
                    registry.add("reward.level-policy.levels[$index].required-total-experience") { required }
                }
            }
        }
    }
