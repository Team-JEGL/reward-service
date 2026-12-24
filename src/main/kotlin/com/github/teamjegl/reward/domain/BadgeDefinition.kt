package com.github.teamjegl.reward.domain

import java.util.UUID

enum class DefinitionStatus { ACTIVE, INACTIVE }

/** Whether a definition may be shown before it is earned (`condition_visibility`). */
enum class ConditionVisibility { PUBLIC, HIDDEN }

/**
 * An operator's request to register a badge definition (D-V41-108). [code] is required, unique per table and never
 * changes afterwards. [launchFlag] is optional and defaults to launched, like the column default.
 */
data class BadgeDraft(
    val code: String,
    val names: Map<String, String>,
    val status: DefinitionStatus = DefinitionStatus.INACTIVE,
    val conditionVisibility: ConditionVisibility = ConditionVisibility.PUBLIC,
    val launchFlag: Boolean = true,
    val maxAwardCount: Int? = 1,
    val badgeId: UUID = newId(),
) {
    init {
        requireUuidV7(badgeId)
        require(DEFINITION_CODE.matches(code)) { "Invalid definition code" }
        require(maxAwardCount == null || maxAwardCount > 0)
    }
}

/** Administrator representation of a badge definition. Public responses never include [code] or [launchFlag]. */
data class AdminBadge(
    val badgeId: UUID,
    val code: String,
    val names: Map<String, String>,
    val status: DefinitionStatus,
    val conditionVisibility: ConditionVisibility,
    val launchFlag: Boolean,
    val maxAwardCount: Int?,
)

val DEFINITION_CODE = Regex("^[A-Z][A-Z0-9]{1,15}$")
