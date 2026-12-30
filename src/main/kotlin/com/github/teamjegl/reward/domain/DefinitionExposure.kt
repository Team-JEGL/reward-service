package com.github.teamjegl.reward.domain

import java.time.Instant
import java.util.UUID

enum class DefinitionKind { BADGE, TITLE }

/** Published exposure state of a definition (D-V41-132). Unrelated to an award's display setting. */
enum class ExposureVisibility { PUBLIC, HIDDEN }

/** Current exposure state of one definition. [version] rises with every change, whoever makes it. */
data class DefinitionExposure(
    val definitionId: UUID,
    val visibility: ExposureVisibility,
    val version: Long,
    val changedAt: Instant,
)
