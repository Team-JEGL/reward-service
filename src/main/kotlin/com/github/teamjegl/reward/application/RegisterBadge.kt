package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.AdminBadge
import com.github.teamjegl.reward.domain.BadgeDraft
import com.github.teamjegl.reward.domain.DefinitionKind
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

interface BadgeDefinitionStore {
    /** Inserts the definition, or returns null when its ID or code is already registered. */
    fun insert(draft: BadgeDraft): AdminBadge?
}

class BadgeDefinitionConflict : RuntimeException("Badge definition ID or code is already registered")

/**
 * Registers a badge definition for operators and answers the administrator representation, including the stored
 * code and launch flag. The HTTP administration API is deferred with the operator permission matrix (D-B16).
 */
@Service
class RegisterBadge(
    private val store: BadgeDefinitionStore,
    private val exposures: DefinitionExposureEvents,
) {
    @Transactional
    fun register(draft: BadgeDraft): AdminBadge =
        exposures.recording(DefinitionKind.BADGE, draft.badgeId) {
            store.insert(draft) ?: throw BadgeDefinitionConflict()
        }
}
