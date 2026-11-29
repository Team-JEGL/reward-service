package com.github.teamjegl.reward.adapter.kafka

import com.github.teamjegl.reward.application.CompletionRewardMismatch
import com.github.teamjegl.reward.application.GrantCompletionReward
import com.github.teamjegl.reward.application.RewardService
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.stereotype.Component
import org.springframework.util.backoff.FixedBackOff

const val CHALLENGE_TOPIC = "challenge.participation.events"
const val REWARD_DLT = "$CHALLENGE_TOPIC.reward-service.dlt"
private const val RETRY_INTERVAL_MS = 1_000L
private const val RETRIES = 2L

@Component
@ConditionalOnProperty("reward.kafka.enabled", havingValue = "true", matchIfMissing = true)
class RewardKafkaListener(
    private val reader: CompletionEventReader,
    private val rewards: GrantCompletionReward,
    rewardService: RewardService,
) {
    init {
        rewardService.levelPolicy()
    }

    @KafkaListener(topics = [CHALLENGE_TOPIC], groupId = "reward-service")
    fun receive(record: ConsumerRecord<String, String>) {
        reader.read(record)?.let(rewards::grant)
    }
}

@Configuration(proxyBeanMethods = false)
class RewardKafkaConfiguration {
    @Bean
    fun kafkaErrorHandler(template: KafkaTemplate<String, String>): DefaultErrorHandler {
        val dlt = DeadLetterPublishingRecoverer(template) { _, _ -> TopicPartition(REWARD_DLT, -1) }
        dlt.setFailIfSendResultIsError(true)
        return DefaultErrorHandler(dlt, FixedBackOff(RETRY_INTERVAL_MS, RETRIES)).apply {
            addNotRetryableExceptions(InvalidCompletionEvent::class.java, CompletionRewardMismatch::class.java)
        }
    }
}
