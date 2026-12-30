package com.github.teamjegl.reward.adapter.kafka

import com.github.teamjegl.reward.application.DefinitionExposureSettings
import com.github.teamjegl.reward.application.RepublishDefinitionExposure
import com.github.teamjegl.reward.application.exposureLane
import com.github.teamjegl.reward.domain.DefinitionKind
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler
import org.springframework.stereotype.Component

private const val SCHEDULER = "definitionExposureScheduler"

@Configuration
class DefinitionExposureScheduling {
    /** One thread per kind. Not a default candidate, so Spring Boot still creates the scheduler of the main relay. */
    @Bean(SCHEDULER, defaultCandidate = false)
    fun definitionExposureScheduler() =
        ThreadPoolTaskScheduler().apply {
            poolSize = DefinitionKind.entries.size
            setThreadNamePrefix("definition-exposure-")
        }
}

/**
 * Relays definition state events apart from every other event. A send can block for a minute when a topic is missing
 * or not writable, so each kind has its own lane and thread. While a kind is OFF its lane stays unsent.
 */
@Component
@ConditionalOnProperty("reward.kafka.enabled", havingValue = "true", matchIfMissing = true)
class DefinitionExposureRelay(
    private val settings: DefinitionExposureSettings,
    private val relay: RewardOutboxRelay,
    private val republish: RepublishDefinitionExposure,
) {
    @Scheduled(fixedDelay = 250, scheduler = SCHEDULER)
    fun relayBadges() = relay(DefinitionKind.BADGE)

    @Scheduled(fixedDelay = 250, scheduler = SCHEDULER)
    fun relayTitles() = relay(DefinitionKind.TITLE)

    private fun relay(kind: DefinitionKind) {
        if (!settings.enabled(kind)) return
        relay.publish(exposureLane(kind))
        republish.step(kind)
    }
}
