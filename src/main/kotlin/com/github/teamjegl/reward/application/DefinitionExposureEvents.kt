package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.DefinitionExposure
import com.github.teamjegl.reward.domain.DefinitionKind
import com.github.teamjegl.reward.domain.newId
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

interface DefinitionExposureStore {
    fun find(
        kind: DefinitionKind,
        id: UUID,
    ): DefinitionExposure?

    /** Current states in ID order, starting after [after]. */
    fun page(
        kind: DefinitionKind,
        after: UUID?,
        limit: Int,
    ): List<DefinitionExposure>

    /** Sets both values. Returns false for an unknown definition. */
    fun update(
        kind: DefinitionKind,
        id: UUID,
        visibility: ConditionVisibility,
        launched: Boolean,
    ): Boolean
}

class DefinitionNotFound : RuntimeException("Definition does not exist")

/**
 * Switches for publishing definition states, separate for badges and titles: state events, their republication and the
 * `definitionExposure` field of granted events. Default OFF: only an explicit `true` turns a kind on. While a kind is
 * OFF its changes still raise the stored version, and a later republication sends them. OFF publishes nothing, so it
 * never withdraws a state that consumers already keep.
 * A republish ID names one republication run; a blank value (default) runs none.
 */
@Component
class DefinitionExposureSettings(
    @Value("\${reward.badge.definition-exposure.enabled:false}") badgeEnabled: String,
    @Value("\${reward.title.definition-exposure.enabled:false}") titleEnabled: String,
    @Value("\${reward.badge.definition-exposure.republish-id:}") badgeRepublishId: String,
    @Value("\${reward.title.definition-exposure.republish-id:}") titleRepublishId: String,
    @param:Value("\${reward.definition-exposure.republish-batch-size:50}") val republishBatchSize: Int,
) {
    private val enabled =
        mapOf(
            DefinitionKind.BADGE to (badgeEnabled.trim() == "true"),
            DefinitionKind.TITLE to (titleEnabled.trim() == "true"),
        )
    private val republishIds =
        mapOf(DefinitionKind.BADGE to badgeRepublishId, DefinitionKind.TITLE to titleRepublishId)
            .mapValues { (_, id) -> id.trim().ifEmpty { null }?.let(UUID::fromString) }

    init {
        require(republishBatchSize > 0)
    }

    fun enabled(kind: DefinitionKind): Boolean = enabled.getValue(kind)

    fun republishId(kind: DefinitionKind): UUID? = republishIds.getValue(kind)
}

@Component
class DefinitionExposureEvents(
    private val store: DefinitionExposureStore,
    private val outbox: RewardOutbox,
    private val settings: DefinitionExposureSettings,
) {
    /**
     * Runs [change] and records one state event in the same transaction when the definition's version rose. A
     * concurrent change may cause a repeated event with the same version and state, never a missing one.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    fun <T> recording(
        kind: DefinitionKind,
        id: UUID,
        change: () -> T,
    ): T {
        if (!settings.enabled(kind)) return change()
        val before = store.find(kind, id)?.version
        val result = change()
        store.find(kind, id)?.takeIf { it.version != before }?.let { outbox.append(definitionExposureEvent(kind, it)) }
        return result
    }

    /**
     * Optional `data.definitionExposure` of a granted event. Null while the kind is OFF, so that no channel carries a
     * state before operators have checked the definitions. Call it after the award insert, which keeps the definition
     * locked until the grant commits.
     */
    fun grantField(
        kind: DefinitionKind,
        id: UUID,
    ): Map<String, Any>? = if (settings.enabled(kind)) store.find(kind, id)?.stateFields() else null
}

/**
 * Changes whether a definition may be shown before it is earned and whether it is launched. Internal entry point for
 * operators; the HTTP administration API is deferred with the operator permission matrix (D-B16).
 */
@Service
class ChangeDefinitionExposure(
    private val store: DefinitionExposureStore,
    private val events: DefinitionExposureEvents,
) {
    @Transactional
    fun change(
        kind: DefinitionKind,
        id: UUID,
        visibility: ConditionVisibility,
        launched: Boolean,
    ): DefinitionExposure {
        events.recording(kind, id) {
            if (!store.update(kind, id, visibility, launched)) throw DefinitionNotFound()
        }
        return checkNotNull(store.find(kind, id))
    }
}

private fun DefinitionExposure.stateFields(): Map<String, Any> {
    val state = visibility.name
    return mapOf("visibility" to state, "version" to version)
}

private data class ExposureEventNames(
    val type: String,
    val topic: String,
    val service: String,
    val subject: String,
    val idField: String,
)

private val BADGE_EXPOSURE =
    ExposureEventNames(
        "badge.award.definition-exposure-changed.v1",
        BADGE_AWARD_TOPIC,
        "badge-service",
        "badge-definition",
        "badgeId",
    )

private val TITLE_EXPOSURE =
    ExposureEventNames(
        "title.award.definition-exposure-changed.v1",
        TITLE_AWARD_TOPIC,
        "reward-service",
        "title-definition",
        "titleId",
    )

/** Each call creates a new event ID; the version and change time always come from the definition. */
internal fun definitionExposureEvent(
    kind: DefinitionKind,
    exposure: DefinitionExposure,
): RewardResultEvent {
    val names = if (kind == DefinitionKind.BADGE) BADGE_EXPOSURE else TITLE_EXPOSURE
    val eventId = newId()
    val time = exposure.changedAt.toString()
    val envelope =
        mapOf(
            "specversion" to "1.0",
            "id" to eventId,
            "type" to names.type,
            "source" to "/${names.service}",
            "subject" to "${names.subject}/${exposure.definitionId}",
            "time" to time,
            "datacontenttype" to "application/json",
            "dataschema" to "urn:team-jegl:contracts:${names.service}:event:${names.type}",
            "partitionkey" to exposure.definitionId,
            "data" to
                mapOf(names.idField to exposure.definitionId) + exposure.stateFields() + mapOf("changedAt" to time),
        )
    return RewardResultEvent(
        eventId,
        names.topic,
        exposure.definitionId,
        exposure.changedAt,
        envelope,
        exposureLane(kind),
    )
}

internal fun exposureLane(kind: DefinitionKind): OutboxLane =
    when (kind) {
        DefinitionKind.BADGE -> OutboxLane.BADGE_EXPOSURE
        DefinitionKind.TITLE -> OutboxLane.TITLE_EXPOSURE
    }
