package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.CompletionReward
import com.github.teamjegl.reward.application.CompletionRewardMismatch
import com.github.teamjegl.reward.application.RewardInbox
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.util.UUID

@Repository
class JdbcRewardInbox(
    private val db: JdbcClient,
) : RewardInbox {
    override fun claim(eventId: UUID): Boolean =
        db
            .sql("INSERT INTO reward_inbox (event_id) VALUES (?) ON CONFLICT DO NOTHING")
            .param(eventId)
            .update() == 1

    override fun claimCompletion(event: CompletionReward): Boolean {
        val badgeIds = event.badgeIds.sorted().joinToString(",", "{", "}")
        val inserted =
            db
                .sql(
                    """
                    INSERT INTO reward_completion (completion_id, user_id, experience, points, badge_ids)
                    VALUES (?, ?, ?, ?, CAST(? AS uuid[])) ON CONFLICT DO NOTHING
                    """.trimIndent(),
                ).param(event.completionId)
                .param(event.userId)
                .param(event.experience)
                .param(event.points)
                .param(badgeIds)
                .update()
        if (inserted == 1) return true

        // After a conflicting insert commits, this statement sees its committed snapshot.
        val equivalent =
            db
                .sql(
                    """
                    SELECT user_id = ? AND experience = ? AND points = ?
                        AND (badge_ids IS NULL OR badge_ids = CAST(? AS uuid[]))
                    FROM reward_completion WHERE completion_id = ?
                    """.trimIndent(),
                ).param(event.userId)
                .param(event.experience)
                .param(event.points)
                .param(badgeIds)
                .param(event.completionId)
                .query(Boolean::class.javaObjectType)
                .single()
        if (!equivalent) throw CompletionRewardMismatch()
        return false
    }
}
