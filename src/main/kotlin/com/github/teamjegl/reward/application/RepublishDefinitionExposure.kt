package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.DefinitionKind
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

/** Position of an unfinished run. [lastDefinitionId] is null before the first batch. */
data class RepublishCursor(
    val lastDefinitionId: UUID?,
)

interface DefinitionExposureRepublishStore {
    /** Starts or resumes a run and locks it for the transaction. Returns null when the run is complete. */
    fun open(
        kind: DefinitionKind,
        runId: UUID,
    ): RepublishCursor?

    fun advance(
        kind: DefinitionKind,
        runId: UUID,
        lastDefinitionId: UUID,
    )

    fun complete(
        kind: DefinitionKind,
        runId: UUID,
    )

    fun hasPending(lane: OutboxLane): Boolean
}

/**
 * Republishes the current state of every definition of one kind, once per configured run ID across restarts and
 * instances. Events get new IDs and keep the stored version and change time.
 */
@Service
class RepublishDefinitionExposure(
    private val store: DefinitionExposureStore,
    private val runs: DefinitionExposureRepublishStore,
    private val outbox: RewardOutbox,
    private val settings: DefinitionExposureSettings,
) {
    /**
     * Records the next small batch, but only after the previous one has been relayed. The batch and its position
     * commit together, so an interrupted run resumes without gaps. A run completes once its last batch is relayed.
     */
    @Transactional
    fun step(kind: DefinitionKind) {
        val runId = settings.republishId(kind)
        if (runId == null || !settings.enabled(kind)) return
        val cursor = runs.open(kind, runId)
        if (cursor == null || runs.hasPending(exposureLane(kind))) return
        val batch = store.page(kind, cursor.lastDefinitionId, settings.republishBatchSize)
        if (batch.isEmpty()) {
            runs.complete(kind, runId)
        } else {
            batch.forEach { outbox.append(definitionExposureEvent(kind, it)) }
            runs.advance(kind, runId, batch.last().definitionId)
        }
    }
}
