package com.github.teamjegl.reward.adapter

/**
 * Definitions a public catalog may reveal: ACTIVE, with a public condition, and launched. Listing, cursor checks and
 * any future count over a public catalog use this same condition so that a hidden, inactive, unlaunched and unknown
 * definition are indistinguishable. Owners' award lists do not apply it.
 */
internal const val LISTED = "d.status = 'ACTIVE' AND d.condition_visibility = 'PUBLIC' AND d.launch_flag"

/**
 * Definitions whose published exposure state is PUBLIC (D-V41-132): listed and registered with a code. A definition
 * registered implicitly by its first grant has no code and is HIDDEN. When this rule or one of its inputs changes, a
 * migration must raise every `exposure_version` and extend the V15 trigger to the new inputs.
 */
internal const val EXPOSED = "$LISTED AND d.code IS NOT NULL"
