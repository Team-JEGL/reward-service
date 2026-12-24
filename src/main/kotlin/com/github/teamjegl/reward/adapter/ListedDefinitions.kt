package com.github.teamjegl.reward.adapter

/**
 * Definitions a public catalog may reveal: ACTIVE, with a public condition, and launched. Listing, cursor checks and
 * any future count over a public catalog use this same condition so that a hidden, inactive, unlaunched and unknown
 * definition are indistinguishable. Owners' award lists do not apply it.
 */
internal const val LISTED = "d.status = 'ACTIVE' AND d.condition_visibility = 'PUBLIC' AND d.launch_flag"
