package com.github.teamjegl.reward

import com.github.teamjegl.reward.adapter.kafka.CHALLENGE_TOPIC
import com.github.teamjegl.reward.adapter.kafka.REWARD_DLT
import com.github.teamjegl.reward.application.BADGE_AWARD_TOPIC
import com.github.teamjegl.reward.application.BadgeGrantMismatch
import com.github.teamjegl.reward.application.CompletionReward
import com.github.teamjegl.reward.application.CompletionRewardMismatch
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.GrantCompletionReward
import com.github.teamjegl.reward.application.RewardService
import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.Change
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.Source
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AlterConfigOp
import org.apache.kafka.clients.admin.ConfigEntry
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.ConfigResource
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.NullSource
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.RetryListener
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import java.sql.Types
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Suppress("TooManyFunctions")
@SpringBootTest(
    properties = [
        "reward.level-policy.version=1",
        "reward.level-policy.levels[0].level=1",
        "reward.level-policy.levels[0].required-total-experience=0",
        "reward.level-policy.levels[1].level=2",
        "reward.level-policy.levels[1].required-total-experience=5",
        "reward.level-policy.levels[2].level=3",
        "reward.level-policy.levels[2].required-total-experience=10",
    ],
)
class RewardKafkaTest {
    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var service: RewardService

    @Autowired
    private lateinit var grants: GrantCompletionReward

    @Autowired
    private lateinit var badges: GrantBadge

    @Autowired
    private lateinit var db: JdbcClient

    @Autowired
    private lateinit var transaction: TransactionTemplate

    @Autowired
    private lateinit var errorHandler: DefaultErrorHandler

    @Test
    fun `redelivery and republished completion only credit once`() {
        val user = newId()
        val completion = newId()
        val rewards = """[{"kind":"EXPERIENCE","amount":12},{"kind":"POINT","amount":9}]"""
        val original =
            completionRecord(userId = user.toString(), completionId = completion.toString(), rewards = rewards)
        send(original)
        send(original)
        send(
            completionRecord(
                userId = user.toString(),
                completionId = completion.toString(),
                participationId = original.key(),
                rewards = rewards,
            ),
        )
        val marker = newId()
        send(completionRecord(userId = marker.toString(), participationId = original.key(), rewards = rewards))
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(service.summary(marker).pointBalance).isEqualTo(9)
            assertThat(service.summary(user).pointBalance).isEqualTo(9)
            assertThat(service.summary(user).totalExperience).isEqualTo(12)
            assertThat(service.page(user, Asset.EXPERIENCE, null, 10).items).hasSize(1)
            assertThat(service.page(user, Asset.POINT, null, 10).items).hasSize(1)
        }
    }

    @Test
    fun `republished completion cannot add a new asset`() {
        val user = newId().toString()
        val completion = newId().toString()
        val first = completionRecord(userId = user, completionId = completion, rewards = "[]")
        val changed =
            completionRecord(
                participationId = first.key(),
                userId = user,
                completionId = completion,
                rewards = """[{"kind":"POINT","amount":9}]""",
            )
        send(first)
        send(changed)
        waitForDeadLetters(changed)
        assertThat(inboxCount(first)).isEqualTo(1)
        assertThat(inboxCount(changed)).isZero()
        assertThat(service.summary(UUID.fromString(user)).totalExperience).isZero()
        assertThat(service.summary(UUID.fromString(user)).pointBalance).isZero()
    }

    @Test
    fun `invalid events reach DLT without credits`() {
        val user = newId()
        val invalid = completionRecord(userId = user.toString(), rewards = """[{"kind":"POINT","amount":0}]""")
        send(invalid)
        waitForDeadLetters(invalid)
        assertThat(service.summary(user).pointBalance).isZero()
        assertThat(service.summary(user).totalExperience).isZero()
        assertThat(inboxCount(invalid)).isZero()
    }

    @Test
    fun `failed balance update rolls back inbox and new equivalent delivery can succeed`() {
        val user = newId()
        service.apply(Mutation(newId(), "setup", user, Change.POINT_CREDIT, Long.MAX_VALUE, Source("TEST", newId())))
        val record =
            completionRecord(
                userId = user.toString(),
                rewards = """[{"kind":"EXPERIENCE","amount":1},{"kind":"POINT","amount":1}]""",
            )
        verifyDltRecovery(record)
        assertThat(inboxCount(record)).isZero()
        assertThat(service.summary(user).totalExperience).isZero()
        assertThat(service.page(user, Asset.EXPERIENCE, null, 10).items).isEmpty()
        assertThat(outboxCount(user.toString())).isZero()
        service.apply(Mutation(newId(), "setup", user, Change.POINT_DEBIT, 1, Source("TEST", newId())))
        send(record)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(inboxCount(record)).isEqualTo(1)
            assertThat(service.summary(user).pointBalance).isEqualTo(Long.MAX_VALUE)
            assertThat(service.summary(user).totalExperience).isEqualTo(1)
        }
    }

    @Test
    fun `concurrent redelivery and equivalent republication pay once`() {
        val first = CompletionReward(newId(), newId(), newId(), experience = 5, points = 7)
        assertThat(concurrentGrants(first, first, first.copy(eventId = newId()))).containsOnly(true)
        assertThat(service.summary(first.userId).totalExperience).isEqualTo(5)
        assertThat(service.summary(first.userId).pointBalance).isEqualTo(7)
        assertThat(service.page(first.userId, Asset.EXPERIENCE, null, 10).items).hasSize(1)
        assertThat(service.page(first.userId, Asset.POINT, null, 10).items).hasSize(1)
        assertThat(outboxCount(first.userId.toString())).isEqualTo(2)
    }

    @Test
    fun `concurrent conflicting snapshots commit only the winning grant`() {
        val first = CompletionReward(newId(), newId(), newId(), experience = 0, points = 7)
        val second = first.copy(eventId = newId(), points = 9)
        val results = concurrentGrants(first, second)
        assertThat(results).containsExactlyInAnyOrder(true, false)
        val winner = if (results.first()) first else second
        assertThat(service.summary(first.userId).pointBalance).isEqualTo(winner.points)
        assertThat(service.page(first.userId, Asset.POINT, null, 10).items).hasSize(1)
    }

    @Test
    fun `publishes XP and one level increase with stable IDs on replay`() {
        val user = newId().toString()
        val correlation = newId().toString()
        val completion =
            completionRecord(userId = user) {
                it.replaceFirst("{", """{"correlationid":"$correlation",""")
            }
        send(completion)
        send(completion)
        val events = resultRecords(user, 2).associateBy { it.topic() }
        val level = events.getValue("reward.level.events")
        val xp = events.getValue("reward.experience.events")
        val cause =
            RewardEventContract.json
                .readTree(completion.value())
                .path("id")
                .asText()
        val xpEvent =
            RewardEventContract.verify(xp, "reward.experience.granted.v1", "experience-account", cause, correlation)
        val levelEvent =
            RewardEventContract.verify(level, "reward.level.increased.v1", "user-level", cause, correlation)
        val levelData = levelEvent.path("data")
        assertThat(levelData.path("previousLevel").asInt()).isEqualTo(1)
        assertThat(levelData.path("newLevel").asInt()).isEqualTo(3)
        assertThat(levelData.path("triggeringLedgerEntryId")).isEqualTo(xpEvent.path("data").path("ledgerEntryId"))
        await().atMost(Duration.ofSeconds(15)).untilAsserted {
            assertThat(outboxCount(user, publishedOnly = true)).isEqualTo(2)
        }
        assertThat(outboxCount(user)).isEqualTo(2)

        db
            .sql("UPDATE outbox_event SET published_at = NULL WHERE id = ?")
            .param(UUID.fromString(levelEvent.path("id").asText()))
            .update()
        val publishedAgain = resultRecords(user, 3).filter { it.topic() == level.topic() }
        assertThat(publishedAgain.map { it.value() }).containsExactly(level.value(), level.value())
    }

    @Test
    fun `completion publishes one badge event across redeliveries and different completions`() {
        val user = newId()
        val badge = newId()
        val completion = newId()
        val correlation = newId()
        val rewards = """[{"kind":"BADGE","badgeId":"$badge"}]"""
        val first =
            completionRecord(userId = "$user", completionId = "$completion", rewards = rewards) {
                it.replaceFirst("{", """{"correlationid":"$correlation",""")
            }
        val republished = completionRecord(first.key(), "$user", "$completion", rewards = rewards)
        val next =
            completionRecord(
                first.key(),
                "$user",
                rewards = """[{"kind":"BADGE","badgeId":"$badge"},
                    {"kind":"EXPERIENCE","amount":5},{"kind":"POINT","amount":7}]""",
            )
        send(first)
        send(first)
        send(republished)
        send(next)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(inboxCount(republished)).isEqualTo(1)
            assertThat(inboxCount(next)).isEqualTo(1)
        }
        assertThat(service.summary(user).totalExperience).isEqualTo(5)
        assertThat(service.summary(user).pointBalance).isEqualTo(7)
        val awards = challengeAwards(user, badge)
        assertThat(awards).hasSize(1)
        val key = awards.single().toString()
        val record = resultRecords(key, 1, listOf(BADGE_AWARD_TOPIC)).single()
        val cause =
            RewardEventContract.json
                .readTree(first.value())
                .path("id")
                .asText()
        val event = RewardEventContract.verify(record, "badge.award.granted.v1", "award", cause, "$correlation")
        RewardEventContract.verifyEnvelope110(event)
        assertThat(event.at("/data/userId").asText()).isEqualTo("$user")
        assertThat(event.at("/data/badgeId").asText()).isEqualTo("$badge")
        assertThat(event.at("/data/tier").isNull).isTrue()
        assertThat(event.at("/data/badgeVisibility").asText()).isEqualTo("PUBLIC")
        assertThat(event.at("/data/awardSequence").asLong()).isEqualTo(1)
        assertThat(event.at("/data/source/type").asText()).isEqualTo("CHALLENGE_COMPLETION")
        assertThat(event.at("/data/source/id").asText()).isEqualTo("$completion")
        assertThat(outboxCount(key)).isEqualTo(1)
    }

    @Test
    fun `concurrent completions respect the badge limit and changed snapshots are rejected`() {
        val badge = newId()
        val first = CompletionReward(newId(), newId(), newId(), experience = 0, points = 0, badgeIds = setOf(badge))
        defineBadge(badge, 2)
        val second = first.copy(eventId = newId(), completionId = newId())
        val third = first.copy(eventId = newId(), completionId = newId())
        assertThat(concurrentGrants(first, second, third)).containsOnly(true)
        val awards = challengeAwards(first.userId, badge)
        assertThat(awards).hasSize(2).allSatisfy { assertThat(outboxCount(it.toString())).isEqualTo(1) }
        val changed = first.copy(eventId = newId(), badgeIds = setOf(newId()))
        assertThrows<CompletionRewardMismatch> { grants.grant(changed) }
        assertThat(challengeAwards(first.userId, changed.badgeIds.single())).isEmpty()
    }

    @Test
    fun `republished legacy completion does not award a badge retroactively`() {
        val badge = newId()
        val event = CompletionReward(newId(), newId(), newId(), experience = 0, points = 0, badgeIds = setOf(badge))
        db
            .sql("INSERT INTO reward_completion (completion_id, user_id, experience, points) VALUES (?, ?, 0, 0)")
            .param(event.completionId)
            .param(event.userId)
            .update()

        grants.grant(event)

        assertThat(challengeAwards(event.userId, badge)).isEmpty()
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(ints = [1, 2])
    fun `repeat completions award within the configured limit`(limit: Int?) {
        val user = newId()
        val badge = newId()
        val participation = newId()
        defineBadge(badge, limit)
        val records =
            (1..3).map { sequence ->
                completionRecord("$participation", "$user", rewards = """[{"kind":"BADGE","badgeId":"$badge"}]""") {
                    it.replace(""""completionSequence":1""", """"completionSequence":$sequence""")
                }
            }
        send(records.first())
        records.forEach(::send)

        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(inboxCount(records.last())).isEqualTo(1)
        }
        val awards = challengeAwards(user, badge)
        assertThat(awards).hasSize(limit ?: 3).allSatisfy { assertThat(outboxCount(it.toString())).isEqualTo(1) }
    }

    @Test
    fun `admin awards count toward the challenge limit`() {
        val user = newId()
        val badge = newId()
        val admin = BadgeGrant(newId(), badge, user, null, BadgeVisibility.PUBLIC, BadgeSourceType.ADMIN_GRANT, newId())
        assertThat(badges.grant(admin)).isNotNull()
        grants.grant(CompletionReward(newId(), newId(), user, experience = 0, points = 0, badgeIds = setOf(badge)))

        assertThat(challengeAwards(user, badge)).isEmpty()
        assertThat(badges.grant(admin.copy(awardId = newId()))).isNull()
        assertThat(badges.grant(admin)?.grant).isEqualTo(admin)
        assertThat(outboxCount(admin.awardId.toString())).isEqualTo(1)
    }

    @Test
    fun `a delivered completion skips an unlaunched badge without retry or dead letter`() {
        val user = newId()
        val badge = newId()
        db
            .sql("INSERT INTO badge_definition (id, status, launch_flag) VALUES (?, 'ACTIVE', FALSE)")
            .param(badge)
            .update()
        val record =
            completionRecord(
                userId = "$user",
                rewards = """[{"kind":"BADGE","badgeId":"$badge"},{"kind":"EXPERIENCE","amount":4},
                    {"kind":"POINT","amount":6}]""",
            )
        val failures = AtomicInteger()
        errorHandler.setRetryListeners(
            RetryListener { failed, _, _ -> if (failed.value() == record.value()) failures.incrementAndGet() },
        )
        try {
            brokerAdmin().use { admin ->
                val source = send(record)
                await().atMost(Duration.ofSeconds(30)).untilAsserted {
                    assertThat(committedOffset(admin, source)).isGreaterThan(source.offset())
                }
            }
        } finally {
            errorHandler.setRetryListeners()
            db.sql("DELETE FROM badge_definition WHERE id = ?").param(badge).update()
        }

        assertThat(failures.get()).isZero()
        assertThat(inboxCount(record)).isEqualTo(1)
        assertThat(service.summary(user).totalExperience).isEqualTo(4)
        assertThat(service.summary(user).pointBalance).isEqualTo(6)
        assertThat(challengeAwards(user, badge)).isEmpty()
    }

    private fun defineBadge(
        badge: UUID,
        limit: Int?,
    ) {
        db
            .sql("INSERT INTO badge_definition (id, max_award_count) VALUES (?, ?)")
            .param(badge)
            .param(2, limit, Types.INTEGER)
            .update()
    }

    private fun challengeAwards(
        user: UUID,
        badge: UUID,
    ): List<UUID> =
        db
            .sql(
                """
                SELECT id FROM badge_award
                WHERE user_id = ? AND badge_id = ? AND source_type = 'CHALLENGE_COMPLETION'
                """.trimIndent(),
            ).param(user)
            .param(badge)
            .query { row, _ -> requireNotNull(row.getObject("id", UUID::class.java)) }
            .list()

    @Test
    fun `publishes one compatible badge event for repeated grants`() {
        val request =
            BadgeGrant(
                awardId = newId(),
                badgeId = newId(),
                userId = newId(),
                tier = null,
                visibility = BadgeVisibility.PUBLIC,
                sourceType = BadgeSourceType.ADMIN_GRANT,
                sourceId = newId(),
            )
        defineBadge(request.badgeId, null)
        val key = request.awardId.toString()
        transaction.executeWithoutResult {
            badges.grant(request)
            it.setRollbackOnly()
        }
        assertThat(outboxCount(key)).isZero()
        val executor = Executors.newFixedThreadPool(2)
        val start = CountDownLatch(1)
        try {
            val grants =
                List(2) {
                    executor.submit<BadgeAward?> {
                        check(start.await(10, TimeUnit.SECONDS))
                        badges.grant(request)
                    }
                }
            start.countDown()
            val awards = grants.map { it.get(10, TimeUnit.SECONDS) }
            assertThat(awards.first()).isNotNull()
            assertThat(awards).containsOnly(awards.first())
        } finally {
            executor.shutdownNow()
        }
        assertThrows<BadgeGrantMismatch> { badges.grant(request.copy(visibility = BadgeVisibility.HIDDEN)) }
        assertThrows<BadgeGrantMismatch> { badges.grant(request.copy(userId = newId())) }
        assertThat(badges.grant(request.copy(awardId = newId()))?.sequence).isEqualTo(2)
        val record = resultRecords(key, 1, listOf(BADGE_AWARD_TOPIC)).single()
        val event = RewardEventContract.verify(record, "badge.award.granted.v1", "award", null, null)
        RewardEventContract.verifyEnvelope110(event)
        assertThat(event.at("/data/userId").asText()).isEqualTo(request.userId.toString())
        assertThat(event.at("/data/badgeId").asText()).isEqualTo(request.badgeId.toString())
        assertThat(event.at("/data/tier").isNull).isTrue()
        assertThat(event.at("/data/awardSequence").asLong()).isEqualTo(1)
        assertThat(outboxCount(key)).isEqualTo(1)
    }

    private fun outboxCount(
        user: String,
        publishedOnly: Boolean = false,
    ): Long {
        val filter = if (publishedOnly) " AND published_at IS NOT NULL" else ""
        return db
            .sql("SELECT count(*) FROM outbox_event WHERE partition_key = ?$filter")
            .param(user)
            .query(Long::class.javaObjectType)
            .single()
    }

    private fun resultRecords(
        user: String,
        count: Int,
        topics: List<String> = listOf("reward.experience.events", "reward.level.events"),
    ): List<ConsumerRecord<String, String>> =
        consumer().use { consumer ->
            val records = mutableListOf<ConsumerRecord<String, String>>()
            consumer.subscribe(topics)
            await().pollInSameThread().atMost(Duration.ofSeconds(30)).until {
                records += consumer.poll(Duration.ofMillis(250)).filter { it.key() == user }
                records.size >= count
            }
            records
        }

    private fun concurrentGrants(vararg events: CompletionReward): List<Boolean> {
        val ready = CountDownLatch(events.size)
        val start = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(events.size)
        try {
            val futures =
                events.map { event ->
                    executor.submit<Boolean> {
                        ready.countDown()
                        check(start.await(10, TimeUnit.SECONDS))
                        try {
                            grants.grant(event)
                            true
                        } catch (_: CompletionRewardMismatch) {
                            false
                        }
                    }
                }
            check(ready.await(10, TimeUnit.SECONDS))
            start.countDown()
            return futures.map { it.get(10, TimeUnit.SECONDS) }
        } finally {
            executor.shutdownNow()
        }
    }

    private fun verifyDltRecovery(record: ConsumerRecord<String, String>) {
        val attempts = AtomicInteger()
        val failed = CountDownLatch(1)
        errorHandler.setRetryListeners(
            object : RetryListener {
                override fun failedDelivery(
                    consumerRecord: ConsumerRecord<*, *>,
                    ex: Exception?,
                    deliveryAttempt: Int,
                ) {
                    if (consumerRecord.value() == record.value()) {
                        attempts.compareAndSet(deliveryAttempt - 1, deliveryAttempt)
                    }
                }

                override fun recoveryFailed(
                    consumerRecord: ConsumerRecord<*, *>,
                    original: Exception?,
                    failure: Exception,
                ) {
                    if (consumerRecord.value() == record.value()) failed.countDown()
                }
            },
        )
        brokerAdmin().use { admin ->
            setDltLimit(admin, "1")
            val source =
                try {
                    send(record).also {
                        assertThat(failed.await(30, TimeUnit.SECONDS)).isTrue()
                        assertThat(attempts.get()).isEqualTo(3)
                        assertThat(committedOffset(admin, it)).isLessThanOrEqualTo(it.offset())
                    }
                } finally {
                    setDltLimit(admin, null)
                }
            waitForDeadLetters(record)
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                assertThat(committedOffset(admin, source)).isEqualTo(source.offset() + 1)
            }
        }
    }

    private fun setDltLimit(
        admin: Admin,
        limit: String?,
    ) {
        val resource = ConfigResource(ConfigResource.Type.TOPIC, REWARD_DLT)
        val operation = if (limit == null) AlterConfigOp.OpType.DELETE else AlterConfigOp.OpType.SET
        val change = AlterConfigOp(ConfigEntry("max.message.bytes", limit), operation)
        admin.incrementalAlterConfigs(mapOf(resource to listOf(change))).all().get(10, TimeUnit.SECONDS)
    }

    private fun committedOffset(
        admin: Admin,
        source: RecordMetadata,
    ): Long =
        admin
            .listConsumerGroupOffsets("reward-service")
            .partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS)[TopicPartition(source.topic(), source.partition())]
            ?.offset() ?: -1

    private fun inboxCount(record: ConsumerRecord<String, String>): Long {
        val id =
            tools.jackson.databind.json.JsonMapper
                .builder()
                .build()
                .readTree(record.value())
                .get("id")
                .asString()
        return db
            .sql("SELECT count(*) FROM reward_inbox WHERE event_id = ?")
            .param(UUID.fromString(id))
            .query(Long::class.javaObjectType)
            .single()
    }

    private fun send(record: ConsumerRecord<String, String>): RecordMetadata {
        val outbound = ProducerRecord(CHALLENGE_TOPIC, null, record.key(), record.value(), record.headers())
        return kafka.send(outbound).get(10, TimeUnit.SECONDS).recordMetadata
    }

    private fun waitForDeadLetters(vararg records: ConsumerRecord<String, String>) {
        val expected = records.map { it.value() }.toMutableSet()
        consumer().use { consumer ->
            consumer.subscribe(listOf(REWARD_DLT))
            await().pollInSameThread().atMost(Duration.ofSeconds(30)).until {
                consumer.poll(Duration.ofMillis(250)).forEach { expected.remove(it.value()) }
                expected.isEmpty()
            }
        }
    }

    private fun brokerAdmin(): Admin = Admin.create(mapOf("bootstrap.servers" to broker.bootstrapServers))

    companion object {
        private val broker =
            KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.0")).apply {
                start()
                Admin.create(mapOf("bootstrap.servers" to bootstrapServers)).use { admin ->
                    val topics =
                        listOf(
                            CHALLENGE_TOPIC,
                            REWARD_DLT,
                            "reward.experience.events",
                            "reward.level.events",
                            BADGE_AWARD_TOPIC,
                            "title.award.events",
                        ).map { NewTopic(it, 3, 1) }
                    admin.createTopics(topics).all().get(15, TimeUnit.SECONDS)
                }
            }

        internal val bootstrapServers: String get() = broker.bootstrapServers

        internal fun consumer(): KafkaConsumer<String, String> {
            val properties =
                mapOf(
                    "bootstrap.servers" to broker.bootstrapServers,
                    "group.id" to newId().toString(),
                    "auto.offset.reset" to "earliest",
                    "key.deserializer" to "org.apache.kafka.common.serialization.StringDeserializer",
                    "value.deserializer" to "org.apache.kafka.common.serialization.StringDeserializer",
                )
            return KafkaConsumer(properties)
        }

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            TestDatabase.register(registry)
            registry.add("reward.kafka.enabled") { true }
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
        }
    }
}
