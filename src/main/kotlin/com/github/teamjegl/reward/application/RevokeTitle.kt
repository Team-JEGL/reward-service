package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleRevocationReason
import com.github.teamjegl.reward.domain.TitleRevocationRequest
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.requireUuidV7
import org.springframework.beans.factory.annotation.Value
import org.springframework.dao.DuplicateKeyException
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID

class TitleAwardNotFound : RuntimeException("Title award does not exist")

class TitleNotFound : RuntimeException("Title definition does not exist")

class TitleRevocationMismatch : RuntimeException("Title revocation changed for an existing revocation ID")

class TitleRevocationDisabled : RuntimeException("Title revocation is disabled")

const val TITLE_AWARD_REVOKED_ACTION = "TITLE_AWARD_REVOKED"
private const val TITLE_AWARD_TARGET = "title-award"
const val TITLE_REVOCATION_FLAG = "reward.title.revocation.enabled"

/**
 * Gate for title revocation, definition deactivation and their `title.award.revoked.v1` publication. Default OFF:
 * only an explicit `true` turns it on, and a missing or malformed value stays OFF (V41-C2). Turn it on only after the
 * `title.award.events` topic is provisioned and every user-service instance runs its title consumer
 * (`USER_TITLE_AWARD_CONSUMER_ENABLED`, default OFF).
 */
@Component
class TitleRevocationFlag(
    @Value("\${$TITLE_REVOCATION_FLAG:false}") raw: String,
) {
    val enabled: Boolean = raw.trim() == "true"
}

@Service
class RevokeTitle(
    private val store: TitleAwardStore,
    private val outbox: RewardOutbox,
    private val audit: AdminAuditStore,
    private val flag: TitleRevocationFlag,
    transactionManager: PlatformTransactionManager,
) {
    private val transactions = TransactionTemplate(transactionManager)

    /**
     * Revokes one award. The award update, its `title.award.revoked.v1` Outbox record and the audit record commit
     * together. Revoking an already revoked award returns the stored result without a new event or audit record.
     * The flag is checked before the transaction starts, so while it is OFF no connection is taken and nothing is read
     * or written.
     */
    fun revoke(
        request: TitleRevocationRequest,
        actor: RevocationActor,
    ): TitleAward {
        if (!flag.enabled) throw TitleRevocationDisabled()
        return checkNotNull(transactions.execute { revokeInTransaction(request, actor) })
    }

    private fun revokeInTransaction(
        request: TitleRevocationRequest,
        actor: RevocationActor,
    ): TitleAward {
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
        return revoked?.also { record(it, request, actor) } ?: alreadyRevoked(request)
    }

    private fun record(
        award: TitleAward,
        request: TitleRevocationRequest,
        actor: RevocationActor,
    ) {
        val revocation = checkNotNull(award.revocation)
        outbox.append(titleRevokedEvent(award))
        audit.append(
            awardRevocationAudit(
                revocation.eventId,
                TITLE_AWARD_REVOKED_ACTION,
                TITLE_AWARD_TARGET,
                award.id,
                revocation.reason.name,
                request.evidenceId,
                actor,
                revocation.causationId,
                revocation.revokedAt,
            ),
        )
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
        val evidence = audit.find(TITLE_AWARD_REVOKED_ACTION, TITLE_AWARD_TARGET, existing.id.toString())
        val same =
            existing.id == request.awardId && revocation.reason == request.reason &&
                revocation.causationId == request.causationId && evidence?.evidenceId == request.evidenceId
        if (!same) throw TitleRevocationMismatch()
        return existing
    }
}

@Service
class DeactivateTitle(
    private val store: TitleAwardStore,
    private val revokeTitle: RevokeTitle,
    private val exposures: DefinitionExposureEvents,
    private val flag: TitleRevocationFlag,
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
     * own, so a retry with the same arguments resumes with the awards that are still active. Every revocation is
     * audited with [evidenceId] and [actor]. While the revocation flag is OFF the definition stays unchanged.
     */
    fun deactivate(
        titleId: UUID,
        causationId: UUID,
        evidenceId: UUID,
        actor: RevocationActor,
    ): Int {
        if (!flag.enabled) throw TitleRevocationDisabled()
        listOf(causationId, evidenceId).forEach(::requireUuidV7)
        // After this commit no grant can insert an award for the title, so the batches below drain a closed set.
        transactions.executeWithoutResult {
            exposures.recording(DefinitionKind.TITLE, titleId) {
                if (!store.deactivate(titleId)) throw TitleNotFound()
            }
        }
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
                                        evidenceId,
                                        causationId,
                                    ),
                                    actor,
                                )
                            }.size
                    },
                )
            total += revoked
        } while (revoked == batchSize)
        return total
    }
}
