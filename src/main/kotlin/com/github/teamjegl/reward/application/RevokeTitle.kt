package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleRevocationReason
import com.github.teamjegl.reward.domain.TitleRevocationRequest
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.requireUuidV7
import org.springframework.beans.factory.annotation.Value
import org.springframework.dao.DuplicateKeyException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID

class TitleAwardNotFound : RuntimeException("Title award does not exist")

class TitleNotFound : RuntimeException("Title definition does not exist")

class TitleRevocationMismatch : RuntimeException("Title revocation changed for an existing revocation ID")

@Service
class RevokeTitle(
    private val store: TitleAwardStore,
    private val outbox: RewardOutbox,
) {
    /**
     * Internal entry point for trusted callers. The award update and its `title.award.revoked.v1` Outbox record
     * commit together. Revoking an already revoked award returns the stored result without a new event.
     */
    @Transactional
    fun revoke(request: TitleRevocationRequest): TitleAward {
        store.findByRevocationId(request.revocationId)?.let { replayed ->
            return replay(replayed, request)
        }
        val revoked =
            try {
                store.revoke(request)
            } catch (_: DuplicateKeyException) {
                // A concurrent request committed the same revocation ID for another award.
                throw TitleRevocationMismatch()
            }
        return revoked?.also { outbox.append(titleRevokedEvent(it)) } ?: alreadyRevoked(request)
    }

    /** The award is missing or already revoked, possibly by a concurrent request with the same revocation ID. */
    private fun alreadyRevoked(request: TitleRevocationRequest): TitleAward {
        val existing = store.findById(request.awardId) ?: throw TitleAwardNotFound()
        val sameRequest = checkNotNull(existing.revocation).revocationId == request.revocationId
        return if (sameRequest) replay(existing, request) else existing
    }

    private fun replay(
        existing: TitleAward,
        request: TitleRevocationRequest,
    ): TitleAward {
        val revocation = checkNotNull(existing.revocation)
        val same =
            existing.id == request.awardId && revocation.reason == request.reason &&
                revocation.causationId == request.causationId
        if (!same) throw TitleRevocationMismatch()
        return existing
    }
}

@Service
class DeactivateTitle(
    private val store: TitleAwardStore,
    private val revokeTitle: RevokeTitle,
    transactionManager: PlatformTransactionManager,
    @param:Value("\${reward.title.deactivation-batch-size:500}") private val batchSize: Int,
) {
    private val transactions = TransactionTemplate(transactionManager)

    init {
        require(batchSize > 0)
    }

    /**
     * Marks the title INACTIVE, then revokes every active award with one `DEFINITION_DEACTIVATED` event each.
     * [causationId] is the ID of the event or command that triggered the deactivation. Each batch commits on its
     * own, so a retry with the same arguments resumes with the awards that are still active.
     */
    fun deactivate(
        titleId: UUID,
        causationId: UUID,
    ): Int {
        requireUuidV7(causationId)
        // After this commit no grant can insert an award for the title, so the batches below drain a closed set.
        transactions.executeWithoutResult { if (!store.deactivate(titleId)) throw TitleNotFound() }
        var total = 0
        do {
            val revoked =
                checkNotNull(
                    transactions.execute {
                        store
                            .lockActiveAwards(titleId, batchSize)
                            .onEach { awardId ->
                                revokeTitle.revoke(
                                    TitleRevocationRequest(
                                        newId(),
                                        awardId,
                                        TitleRevocationReason.DEFINITION_DEACTIVATED,
                                        causationId,
                                    ),
                                )
                            }.size
                    },
                )
            total += revoked
        } while (revoked == batchSize)
        return total
    }
}
