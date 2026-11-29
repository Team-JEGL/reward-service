package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.CompletionReward
import com.github.teamjegl.reward.application.GrantCompletionReward
import com.github.teamjegl.reward.application.RewardService
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.http.HttpStatus
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class UnconfiguredLevelPolicyTest
    @Autowired
    constructor(
        @LocalServerPort
        private val port: Int,
        private val grants: GrantCompletionReward,
        private val rewards: RewardService,
        private val db: JdbcClient,
    ) {
        @Test
        fun `default HTTP summary and policy error match OpenAPI schemas`() {
            val token = MockIssuer.token(newId().toString(), "reward:read", user = true)
            val summary = get("/rewards/me", token)
            assertThat(summary.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations("RewardSummary", summary.body())).isEmpty()
            assertThat(OpenApiContract.violations("RewardSummaryLevelPolicyUnconfigured", summary.body())).isEmpty()
            assertThat(OpenApiContract.violations("RewardSummaryWithLevel", summary.body())).isNotEmpty()

            val policy = get("/level-policy")
            assertThat(policy.statusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE.value())
            assertThat(policy.body()).contains("REWARD_LEVEL_POLICY_UNCONFIGURED")
            assertThat(OpenApiContract.violations("Problem", policy.body())).isEmpty()
        }

        @Test
        fun `partial bound policy fails application startup`() {
            assertThatThrownBy { startApplication("reward.level-policy.version=1").close() }
                .hasRootCauseMessage("Level policy needs at least one level")
            assertThatThrownBy {
                startApplication(
                    "reward.level-policy.levels[0].level=1",
                    "reward.level-policy.levels[0].required-total-experience=0",
                ).close()
            }.hasRootCauseMessage("reward.level-policy.version is required")
        }

        @Test
        fun `enabled Kafka requires level policy at startup`() {
            assertThatThrownBy { startApplication("reward.kafka.enabled=true").close() }
                .hasRootCauseMessage("REWARD_LEVEL_POLICY_UNCONFIGURED")
        }

        @Test
        fun `an XP completion requires configured level policy before any asset is credited`() {
            val userId = newId()
            val event = CompletionReward(newId(), newId(), userId, experience = 1, points = 1)
            assertThatThrownBy { grants.grant(event) }.hasMessage("REWARD_LEVEL_POLICY_UNCONFIGURED")
            assertThat(rewards.summary(userId).totalExperience).isZero()
            assertThat(rewards.summary(userId).pointBalance).isZero()
            val inbox = db.sql("SELECT count(*) FROM reward_inbox WHERE event_id = ?").param(event.eventId)
            assertThat(inbox.query(Long::class.javaObjectType).single()).isZero()
            val completion =
                db.sql("SELECT count(*) FROM reward_completion WHERE completion_id = ?").param(event.completionId)
            assertThat(completion.query(Long::class.javaObjectType).single()).isZero()

            startApplication(
                "reward.level-policy.version=1",
                "reward.level-policy.levels[0].level=1",
                "reward.level-policy.levels[0].required-total-experience=0",
            ).use { configured ->
                configured.getBean(GrantCompletionReward::class.java).grant(event)
            }
            assertThat(inbox.query(Long::class.javaObjectType).single()).isEqualTo(1)
            assertThat(completion.query(Long::class.javaObjectType).single()).isEqualTo(1)
            assertThat(rewards.summary(userId).totalExperience).isEqualTo(1)
            assertThat(rewards.summary(userId).pointBalance).isEqualTo(1)
        }

        @Suppress("SpreadOperator")
        private fun startApplication(vararg settings: String): ConfigurableApplicationContext {
            val properties = mutableMapOf<String, Any>("server.port" to 0)
            TestDatabase.register { key, value -> properties[key] = checkNotNull(value.get()) }
            for (setting in settings) {
                properties[setting.substringBefore('=')] = setting.substringAfter('=')
            }
            val args = properties.map { (key, value) -> "--$key=$value" }.toTypedArray()
            return SpringApplicationBuilder(RewardApplication::class.java).run(*args)
        }

        private fun get(
            path: String,
            token: String? = null,
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI.create("http://127.0.0.1:$port/api/v1$path"))
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private val client = HttpClient.newHttpClient()

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) {
                TestDatabase.register(registry)
            }
        }
    }
