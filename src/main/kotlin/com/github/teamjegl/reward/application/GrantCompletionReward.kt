package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.Change
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.Source
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

data class CompletionReward(
    val eventId: UUID,
    val completionId: UUID,
    val userId: UUID,
    val experience: Long,
    val points: Long,
    val correlationId: UUID = eventId,
    val badgeIds: Set<UUID> = emptySet(),
)

class CompletionRewardMismatch : RuntimeException("Challenge completion reward snapshot changed")

interface RewardInbox {
    fun claim(eventId: UUID): Boolean

    fun claimCompletion(event: CompletionReward): Boolean
}

@Service
class GrantCompletionReward(
    private val inbox: RewardInbox,
    private val rewards: RewardService,
    private val badges: GrantBadge,
) {
    @Transactional
    fun grant(event: CompletionReward) {
        if (!inbox.claim(event.eventId) || !inbox.claimCompletion(event)) return
        if (event.experience > 0) grant(event, Change.XP_GRANT, event.experience)
        if (event.points > 0) grant(event, Change.POINT_CREDIT, event.points)
        event.badgeIds.sorted().forEach { badges.grantChallengeCompletion(event, it) }
    }

    private fun grant(
        event: CompletionReward,
        change: Change,
        amount: Long,
    ) {
        val mutation =
            Mutation(
                event.completionId,
                "/challenge-service:${change.name}",
                event.userId,
                change,
                amount,
                Source("CHALLENGE_COMPLETION", event.completionId),
            )
        when (change) {
            Change.XP_GRANT -> rewards.applyCompletionExperience(mutation, event)
            else -> rewards.apply(mutation)
        }
    }
}
