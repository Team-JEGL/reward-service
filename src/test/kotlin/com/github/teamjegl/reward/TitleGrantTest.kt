package com.github.teamjegl.reward

import com.github.teamjegl.reward.adapter.kafka.RewardOutboxRelay
import com.github.teamjegl.reward.application.GrantTitle
import com.github.teamjegl.reward.application.TitleAwardStore
import com.github.teamjegl.reward.application.TitleGrantMismatch
import com.github.teamjegl.reward.application.TitleGrantUnavailable
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.newId
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RecordTooLargeException
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doReturn
import org.mockito.Mockito.mock
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoMoreInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(
    properties = ["spring.flyway.schemas=title_grant_test", "spring.datasource.hikari.schema=title_grant_test"],
)
class TitleGrantTest
    @Autowired
    constructor(
        private val grantTitle: GrantTitle,
        private val db: JdbcClient,
        private val store: TitleAwardStore,
        private val transactionManager: PlatformTransactionManager,
    ) {
        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) {
                TestDatabase.register(registry)
                registry.add("spring.kafka.bootstrap-servers") { RewardKafkaTest.bootstrapServers }
            }
        }

        @BeforeEach
        fun clearAwards() {
            db.sql("TRUNCATE title_award, title_definition, outbox_event").update()
        }

        @Test
        fun `trusted grant writes one event and replays after title deactivation`() {
            val request = request()
            val award = grantTitle.grant(request)
            db.sql("UPDATE title_definition SET status = 'INACTIVE' WHERE id = ?").param(request.titleId).update()
            assertThat(grantTitle.grant(request)).isEqualTo(award)
            assertThrows<TitleGrantMismatch> { grantTitle.grant(request.copy(userId = newId())) }
            assertThrows<TitleGrantUnavailable> { grantTitle.grant(request.copy(idempotencyKey = UUID.randomUUID())) }

            val record =
                db
                    .sql("SELECT * FROM outbox_event WHERE published_at IS NULL")
                    .query { row, _ ->
                        ConsumerRecord(
                            row.getString("topic"),
                            0,
                            0,
                            row.getString("partition_key"),
                            row.getString("payload"),
                        )
                    }.single()
            record.headers().add("content-type", "application/cloudevents+json".toByteArray())
            verifyTitleEvent(record, award)
        }

        @Test
        fun `concurrent requests with one key replay one award`() {
            val request = request()
            val attempts = concurrently(request, request)
            assertThat(attempts.map { it.getOrThrow() }.distinct()).hasSize(1)
            assertOneAwardAndEvent()
        }

        @Test
        fun `concurrent distinct keys cannot grant one title twice`() {
            val request = request()
            val attempts = concurrently(request, request.copy(idempotencyKey = UUID.randomUUID()))
            assertThat(attempts.count { it.isSuccess }).isEqualTo(1)
            assertThat(attempts.single { it.isFailure }.exceptionOrNull())
                .isInstanceOf(TitleGrantUnavailable::class.java)
            assertOneAwardAndEvent()
        }

        @Test
        fun `concurrent key reuse for another title fails`() {
            val request = request()
            val attempts = concurrently(request, request().copy(idempotencyKey = request.idempotencyKey))
            assertThat(attempts.count { it.isSuccess }).isEqualTo(1)
            assertThat(attempts.single { it.isFailure }.exceptionOrNull()).isInstanceOf(TitleGrantMismatch::class.java)
            assertOneAwardAndEvent()
        }

        @Test
        fun `outbox append failure rolls back the award and permits retry`() {
            val request = request()
            val rejectTitleEvent =
                "ALTER TABLE outbox_event ADD CONSTRAINT reject_title_event CHECK (topic <> 'title.award.events')"
            db.sql(rejectTitleEvent).update()
            try {
                assertThrows<DataIntegrityViolationException> { grantTitle.grant(request) }
            } finally {
                db.sql("ALTER TABLE outbox_event DROP CONSTRAINT reject_title_event").update()
            }
            assertThat(store.findByKey(request.idempotencyKey)).isNull()
            assertThat(db.sql("SELECT count(*) FROM outbox_event").query(Long::class.java).single()).isZero()
            grantTitle.grant(request)
            assertOneAwardAndEvent()
        }

        @Test
        fun `relay publishes one version per award key even after duplicate grants`() {
            val request = request()
            val award = grantTitle.grant(request)
            val otherAward = grantTitle.grant(request.copy(userId = newId(), idempotencyKey = UUID.randomUUID()))

            @Suppress("UNCHECKED_CAST")
            val kafka = mock(KafkaTemplate::class.java) as KafkaTemplate<String, String>

            @Suppress("UNCHECKED_CAST")
            val capture =
                ArgumentCaptor.forClass(ProducerRecord::class.java) as ArgumentCaptor<ProducerRecord<String, String>>
            doReturn(CompletableFuture.completedFuture(null)).`when`(kafka).send(any<ProducerRecord<String, String>>())
            val relay = RewardOutboxRelay(db, kafka)
            repeat(2) {
                TransactionTemplate(transactionManager).executeWithoutResult { relay.publish() }
            }

            assertThat(grantTitle.grant(request)).isEqualTo(award)
            TransactionTemplate(transactionManager).executeWithoutResult { relay.publish() }

            verify(kafka, times(2)).send(capture.capture())
            verifyNoMoreInteractions(kafka)
            assertThat(capture.allValues.map { it.key() })
                .containsExactly(award.id.toString(), otherAward.id.toString())
            capture.allValues.forEach { produced ->
                val consumed = ConsumerRecord(produced.topic(), 0, 0, produced.key(), produced.value())
                produced.headers().forEach { consumed.headers().add(it) }
                val event = RewardEventContract.verify(consumed, "title.award.granted.v1", "title-award", null, null)
                assertThat(event.at("/data/version").asInt()).isEqualTo(1)
            }
            assertThat(db.sql("SELECT count(*) FROM outbox_event").query(Long::class.java).single()).isEqualTo(2L)
            val pending =
                db.sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL").query(Long::class.java).single()
            assertThat(pending).isZero()
        }

        @Test
        fun `failed title publication retries once on Kafka and repeated relay adds no records`(
            @Autowired kafka: KafkaTemplate<String, String>,
        ) {
            val request = request()
            val award = grantTitle.grant(request)
            assertThat(grantTitle.grant(request)).isEqualTo(award)
            assertOneAwardAndEvent()

            val transaction = TransactionTemplate(transactionManager)
            val limited = KafkaTemplate(kafka.producerFactory, mapOf("max.request.size" to 1))
            try {
                val failure =
                    assertThrows<Exception> {
                        transaction.executeWithoutResult { RewardOutboxRelay(db, limited).publish() }
                    }
                assertThat(failure).hasRootCauseInstanceOf(RecordTooLargeException::class.java)
            } finally {
                limited.destroy()
            }
            val pending = "SELECT count(*) FROM outbox_event WHERE published_at IS NULL"
            assertThat(db.sql(pending).query(Long::class.java).single()).isEqualTo(1L)

            val relay = RewardOutboxRelay(db, kafka)
            transaction.executeWithoutResult { relay.publish() }
            assertThat(db.sql(pending).query(Long::class.java).single()).isZero()
            val topic = "title.award.events"
            RewardKafkaTest.consumer().use { consumer ->
                val partitions = consumer.partitionsFor(topic).map { TopicPartition(topic, it.partition()) }
                val offsets = consumer.endOffsets(partitions)
                assertThat(offsets.values.sum()).isEqualTo(1L)
                consumer.assign(partitions)
                val records = mutableListOf<ConsumerRecord<String, String>>()
                await().pollInSameThread().atMost(Duration.ofSeconds(30)).until {
                    records.addAll(consumer.poll(Duration.ofMillis(250)).toList())
                }
                verifyTitleEvent(records.single(), award)
                transaction.executeWithoutResult { relay.publish() }
                assertThat(consumer.endOffsets(partitions)).isEqualTo(offsets)
            }
        }

        private fun verifyTitleEvent(
            record: ConsumerRecord<String, String>,
            award: TitleAward,
        ) {
            val event = RewardEventContract.verify(record, "title.award.granted.v1", "title-award", null, null)
            assertThat(event.path("source").asText()).isEqualTo("/reward-service")
            assertThat(event.at("/data/version").asInt()).isEqualTo(1)
            assertThat(event.at("/data/awardId").asText()).isEqualTo(award.id.toString())
            assertThat(event.at("/data/titleId").asText()).isEqualTo(award.grant.titleId.toString())
            assertThat(event.at("/data/userId").asText()).isEqualTo(award.grant.userId.toString())
            assertThat(event.at("/data/grantedAt").asText()).isEqualTo(award.grantedAt.toString())
        }

        private fun request(): TitleGrant {
            val title = newId()
            db
                .sql(
                    """
                    INSERT INTO title_definition (id, names, text_style_key, status)
                    VALUES (?, '{"en":"Explorer"}', 'ink', 'ACTIVE')
                    """.trimIndent(),
                ).param(title)
                .update()
            return TitleGrant(UUID.randomUUID(), newId(), title)
        }

        private fun concurrently(vararg requests: TitleGrant): List<Result<TitleAward>> =
            Executors.newFixedThreadPool(requests.size).use { executor ->
                val ready = CountDownLatch(requests.size)
                val attempts =
                    requests.map { request ->
                        executor.submit<Result<TitleAward>> {
                            ready.countDown()
                            check(ready.await(5, TimeUnit.SECONDS))
                            runCatching { grantTitle.grant(request) }
                        }
                    }
                attempts.map { it.get(10, TimeUnit.SECONDS) }
            }

        private fun assertOneAwardAndEvent() {
            assertThat(db.sql("SELECT count(*) FROM title_award").query(Long::class.java).single()).isEqualTo(1L)
            assertThat(db.sql("SELECT count(*) FROM outbox_event").query(Long::class.java).single()).isEqualTo(1L)
        }
    }
