package com.github.teamjegl.reward.adapter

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
}
