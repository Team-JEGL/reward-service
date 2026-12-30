package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.DefinitionExposure
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.TitleRevocationRequest
import com.github.teamjegl.reward.domain.newId
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

internal const val TITLE_AWARD_TOPIC = "title.award.events"
private const val TITLE_AWARD_GRANTED = "title.award.granted.v1"
private const val TITLE_AWARD_REVOKED = "title.award.revoked.v1"

interface TitleAwardStore {
    fun insert(grant: TitleGrant): TitleAward?

    /** Current state of the definition. [insert] keeps it locked until the grant commits. */
    fun exposure(titleId: UUID): DefinitionExposure?

    fun findByKey(key: UUID): TitleAward?

    fun findById(id: UUID): TitleAward?

    fun findByRevocationId(revocationId: UUID): TitleAward?

    /** Moves an active award to its terminal state. Returns null when the award is missing or already revoked. */
    fun revoke(request: TitleRevocationRequest): TitleAward?

    /** Marks the definition INACTIVE so that no new award can be inserted. Returns false for an unknown title. */
    fun deactivate(titleId: UUID): Boolean

    /** Locks the next active awards of a title in ID order. */
    fun lockActiveAwards(
        titleId: UUID,
        limit: Int,
    ): List<UUID>
}

class TitleGrantMismatch : RuntimeException("Title grant changed for an existing idempotency key")

class TitleGrantUnavailable : RuntimeException("Title is unavailable or has already been granted with a different key")

@Service
class GrantTitle(
    private val store: TitleAwardStore,
    private val outbox: RewardOutbox,
) {
    /**
     * Internal entry point for trusted callers. Retry a grant with the same idempotency key. A user can hold one
     * active award per title; after a revocation a grant with a new key creates a new award ID.
     */
    @Transactional
    fun grant(request: TitleGrant): TitleAward {
        val award = store.insert(request)
        if (award == null) {
            // A separate statement can see the winner of a concurrent insert under READ COMMITTED.
            val existing = store.findByKey(request.idempotencyKey) ?: throw TitleGrantUnavailable()
            if (existing.grant != request) throw TitleGrantMismatch()
            return existing
        }

        val time = award.grantedAt.toString()
        outbox.append(
            titleAwardEvent(
                newId(),
                award,
                TITLE_AWARD_GRANTED,
                time,
                null,
                // An award stream starts with the grant (1) and may end with a revocation (2).
                buildMap {
                    put("version", 1)
                    put("grantedAt", time)
                    store.exposure(request.titleId)?.let { put("definitionExposure", it.toGrantField()) }
                },
            ),
        )
        return award
    }
}

internal fun titleRevokedEvent(award: TitleAward): RewardResultEvent {
    val revocation = checkNotNull(award.revocation)
    val time = revocation.revokedAt.toString()
    return titleAwardEvent(
        revocation.eventId,
        award,
        TITLE_AWARD_REVOKED,
        time,
        revocation.causationId,
        mapOf(
            "version" to 2,
            "revocationId" to revocation.revocationId,
            "reasonCode" to revocation.reason.name,
            "revokedAt" to time,
        ),
    )
}

private fun titleAwardEvent(
    eventId: UUID,
    award: TitleAward,
    type: String,
    time: String,
    causationId: UUID?,
    data: Map<String, Any>,
): RewardResultEvent {
    val envelope =
        buildMap {
            put("specversion", "1.0")
            put("id", eventId)
            put("type", type)
            put("source", "/reward-service")
            put("subject", "title-award/${award.id}")
            put("time", time)
            put("datacontenttype", "application/json")
            put("dataschema", "urn:team-jegl:contracts:reward-service:event:$type")
            put("partitionkey", award.id)
            if (causationId != null) put("causationid", causationId)
            put(
                "data",
                mapOf("awardId" to award.id, "titleId" to award.grant.titleId, "userId" to award.grant.userId) + data,
            )
        }
    val occurredAt = award.revocation?.revokedAt ?: award.grantedAt
    return RewardResultEvent(eventId, TITLE_AWARD_TOPIC, award.id, occurredAt, envelope)
}
