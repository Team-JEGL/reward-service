package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.newId
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

private const val TITLE_AWARD_TOPIC = "title.award.events"
private const val TITLE_AWARD_TYPE = "title.award.granted.v1"

interface TitleAwardStore {
    fun insert(grant: TitleGrant): TitleAward?

    fun findByKey(key: UUID): TitleAward?
}

class TitleGrantMismatch : RuntimeException("Title grant changed for an existing idempotency key")

class TitleGrantUnavailable : RuntimeException("Title is unavailable or has already been granted with a different key")

@Service
class GrantTitle(
    private val store: TitleAwardStore,
    private val outbox: RewardOutbox,
) {
    /** Internal entry point for trusted callers. Retry a grant with the same idempotency key. */
    @Transactional
    fun grant(request: TitleGrant): TitleAward {
        val award = store.insert(request)
        if (award == null) {
            // A separate statement can see the winner of a concurrent insert under READ COMMITTED.
            val existing = store.findByKey(request.idempotencyKey) ?: throw TitleGrantUnavailable()
            if (existing.grant != request) throw TitleGrantMismatch()
            return existing
        }

        val eventId = newId()
        val time = award.grantedAt.toString()
        val envelope =
            mapOf(
                "specversion" to "1.0",
                "id" to eventId,
                "type" to TITLE_AWARD_TYPE,
                "source" to "/reward-service",
                "subject" to "title-award/${award.id}",
                "time" to time,
                "datacontenttype" to "application/json",
                "dataschema" to "urn:team-jegl:contracts:reward-service:event:$TITLE_AWARD_TYPE",
                "partitionkey" to award.id,
                "data" to
                    mapOf(
                        "awardId" to award.id,
                        "titleId" to request.titleId,
                        "userId" to request.userId,
                        // Each immutable award starts its own stream with a single grant.
                        "version" to 1,
                        "grantedAt" to time,
                    ),
            )
        outbox.append(RewardResultEvent(eventId, TITLE_AWARD_TOPIC, award.id, award.grantedAt, envelope))
        return award
    }
}
