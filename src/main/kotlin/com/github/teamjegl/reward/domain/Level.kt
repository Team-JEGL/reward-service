package com.github.teamjegl.reward.domain

data class LevelThreshold(
    val level: Int,
    val requiredTotalExperience: Long,
)

data class LevelStanding(
    val level: Int,
    val policyVersion: Int,
    val nextLevelRequiredTotalExperience: Long?,
)

/** Structure only. Threshold values come from operator configuration once D-B05 is decided. */
data class LevelPolicy(
    val version: Int,
    val levels: List<LevelThreshold>,
) {
    init {
        require(version >= 1) { "Level policy version must be at least 1" }
        require(levels.isNotEmpty()) { "Level policy needs at least one level" }
        require(levels.first().level >= 0) { "Levels must not be negative" }
        require(levels.first().requiredTotalExperience == 0L) { "The first level must require 0 XP" }
        require(levels.last().level >= 1) { "The maximum level must be at least 1" }
        val ordered =
            levels.zipWithNext().all { (lower, upper) ->
                upper.level == lower.level + 1 && upper.requiredTotalExperience > lower.requiredTotalExperience
            }
        require(ordered) { "Levels must be consecutive with strictly increasing required XP" }
    }

    val maxLevel: Int
        get() = levels.last().level

    fun standing(totalExperience: Long): LevelStanding {
        val index = levels.indexOfLast { it.requiredTotalExperience <= totalExperience }
        return LevelStanding(levels[index].level, version, levels.getOrNull(index + 1)?.requiredTotalExperience)
    }
}
