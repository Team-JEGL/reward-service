package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.domain.Rarity
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.Base64
import java.util.UUID

/**
 * D-V41-76 · Duet-D06: Both badges and titles expose 5-tier rarity in public and owned lists, while unlisted
 * (hidden, inactive, unlaunched) definitions never leak through rarity values, per-rarity counts, page flags,
 * cursors, or badge eligibility checks.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DefinitionRarityExposureTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()
        private val created = mutableMapOf<Kind, MutableList<UUID>>()

        enum class Kind(
            val path: String,
            val definitions: String,
            val awards: String,
            val awardColumn: String,
            val idField: String,
            val publicPage: String,
            val ownedPage: String,
        ) {
            BADGE(
                "/badges",
                "badge_definition",
                "badge_award",
                "badge_id",
                "badgeId",
                "BadgeDefinitionPage",
                "OwnedBadgePage",
            ),
            TITLE(
                "/titles",
                "title_definition",
                "title_award",
                "title_id",
                "titleId",
                "TitleDefinitionPage",
                "OwnedTitlePage",
            ),
        }

        data class State(
            val status: String,
            val conditionVisibility: String,
            val launchFlag: Boolean,
            val rarity: Rarity,
        )

        data class Exposure(
            val status: Int,
            val headers: Map<String, List<String>>,
            val body: String,
        )

        @AfterEach
        fun cleanUp() {
            created.forEach { (kind, ids) ->
                db.sql("DELETE FROM ${kind.awards} WHERE ${kind.awardColumn} IN (:ids)").param("ids", ids).update()
                db.sql("DELETE FROM ${kind.definitions} WHERE id IN (:ids)").param("ids", ids).update()
            }
            created.clear()
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `public catalog exposes all five rarity tiers and omits count fields`(kind: Kind) {
            val expected =
                Rarity.entries.mapIndexed { index, rarity ->
                    val id = id(0x10 + index)
                    define(kind, id, State("ACTIVE", "PUBLIC", true, rarity))
                    id.toString() to rarity.name
                }

            val response = get("${kind.path}?limit=100")
            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations(kind.publicPage, response.body())).isEmpty()
            val page = json.readTree(response.body())
            assertThat(page.fieldNames().asSequence().toList())
                .containsExactlyInAnyOrder("items", "nextCursor", "hasNext")
            val observed =
                page["items"]
                    .filter { it[kind.idField].asText().startsWith(PREFIX) }
                    .map { it[kind.idField].asText() to it["rarity"].asText() }
            assertThat(observed).containsExactlyElementsOf(expected)
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `unearned hidden and unlisted definitions never leak via rarity or per-rarity counts`(kind: Kind) {
            val listed = listOf(id(0x10), id(0x30), id(0x50))
            listed.forEach { define(kind, it, State("ACTIVE", "PUBLIC", true, Rarity.COMMON)) }
            val before = snapshots(kind.path)
            before.values.flatten().forEach { (_, body) ->
                assertThat(body).doesNotContain("UNCOMMON", "RARE", "EPIC", "LEGENDARY")
            }

            val unlistedStates =
                listOf(
                    State("ACTIVE", "HIDDEN", true, Rarity.LEGENDARY),
                    State("INACTIVE", "PUBLIC", true, Rarity.EPIC),
                    State("ACTIVE", "PUBLIC", false, Rarity.RARE),
                    State("INACTIVE", "HIDDEN", true, Rarity.UNCOMMON),
                    State("ACTIVE", "HIDDEN", false, Rarity.LEGENDARY),
                    State("INACTIVE", "PUBLIC", false, Rarity.EPIC),
                    State("INACTIVE", "HIDDEN", false, Rarity.RARE),
                )
            val unlistedIds =
                unlistedStates.mapIndexed { index, state ->
                    id(0x20 + index).also { define(kind, it, state) }
                } +
                    listOf(id(0x01), id(0x60)).onEach {
                        define(kind, it, State("ACTIVE", "HIDDEN", true, Rarity.LEGENDARY))
                    }

            val after = snapshots(kind.path)
            assertThat(after).isEqualTo(before)
            after.values.flatten().forEach { (_, body) ->
                assertThat(body).doesNotContain("UNCOMMON", "RARE", "EPIC", "LEGENDARY")
            }

            val unknown = get("${kind.path}?limit=1&cursor=${cursor(id(0x99))}").exposure()
            assertThat(unknown.status).isEqualTo(400)
            unlistedIds.forEach { id ->
                assertThat(get("${kind.path}?limit=1&cursor=${cursor(id)}").exposure())
                    .describedAs(id.toString())
                    .isEqualTo(unknown)
            }
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `owners see rarity for earned hidden and unlisted definitions`(kind: Kind) {
            val owner = newId()
            val token = MockIssuer.token(owner.toString(), "reward:read", user = true)
            val cases =
                listOf(
                    State("ACTIVE", "PUBLIC", true, Rarity.COMMON),
                    State("ACTIVE", "HIDDEN", true, Rarity.UNCOMMON),
                    State("INACTIVE", "HIDDEN", true, Rarity.RARE),
                    State("ACTIVE", "HIDDEN", false, Rarity.EPIC),
                    State("INACTIVE", "HIDDEN", false, Rarity.LEGENDARY),
                )
            val expected =
                cases.mapIndexed { index, state ->
                    val defId = id(0x40 + index)
                    define(kind, defId, state)
                    award(kind, id(0x100 + index), defId, owner)
                    defId.toString() to state.rarity.name
                }

            val response = get("${kind.path}/me?limit=100", token)
            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations(kind.ownedPage, response.body())).isEmpty()
            val items = json.readTree(response.body())["items"]
            assertThat(items.map { it[kind.idField].asText() to it["rarity"].asText() })
                .containsExactlyElementsOf(expected)
        }

        @Test
        fun `badge reward eligibility never reveals rarity for hidden or unknown badges`() {
            val hiddenLegendary = id(0x70)
            define(Kind.BADGE, hiddenLegendary, State("ACTIVE", "HIDDEN", true, Rarity.LEGENDARY))
            val unknownId = id(0x99)
            val token = MockIssuer.token("test-verifier", "reward.badge:verify")

            val hiddenResp = get("/internal/badge-reward-eligibility/$hiddenLegendary", token)
            val unknownResp = get("/internal/badge-reward-eligibility/$unknownId", token)

            assertThat(hiddenResp.statusCode()).isEqualTo(200)
            assertThat(hiddenResp.body()).doesNotContain("rarity", "LEGENDARY")
            assertThat(hiddenResp.exposure(hiddenLegendary)).isEqualTo(unknownResp.exposure(unknownId))
        }

        private fun snapshots(path: String): Map<Int, List<Pair<Int, String>>> =
            listOf(1, 2, 3, 20).associateWith { limit ->
                buildList {
                    var cursor: String? = null
                    do {
                        val response = get("$path?limit=$limit" + (cursor?.let { "&cursor=$it" } ?: ""))
                        add(response.statusCode() to response.body())
                        cursor = json.readTree(response.body())["nextCursor"]?.takeUnless { it.isNull }?.asText()
                        check(response.statusCode() == 200 && size <= MAX_PAGES)
                    } while (cursor != null)
                }
            }

        private fun HttpResponse<String>.exposure(pathId: UUID? = null): Exposure =
            Exposure(
                statusCode(),
                headers().map().filterKeys { !it.equals("date", ignoreCase = true) },
                pathId?.let { body().replace(it.toString(), "{id}") } ?: body(),
            )

        private fun define(
            kind: Kind,
            id: UUID,
            state: State,
        ) {
            val extra = if (kind == Kind.TITLE) ", text_style_key" to ", 'fake-style'" else "" to ""
            db
                .sql(
                    """
                    INSERT INTO ${kind.definitions} (id, status, names, condition_visibility, launch_flag, rarity${extra.first})
                    VALUES (:id, :status, '{"en-US":"Fake"}'::jsonb, :visibility, :launched, :rarity${extra.second})
                    """.trimIndent(),
                ).param("id", id)
                .param("status", state.status)
                .param("visibility", state.conditionVisibility)
                .param("launched", state.launchFlag)
                .param("rarity", state.rarity.name)
                .update()
            created.getOrPut(kind, ::mutableListOf).add(id)
        }

        private fun award(
            kind: Kind,
            id: UUID,
            definition: UUID,
            user: UUID,
        ) {
            val sql =
                if (kind == Kind.BADGE) {
                    """
                    INSERT INTO badge_award (id, badge_id, user_id, visibility, source_type, source_id, award_sequence, granted_at)
                    VALUES (:id, :definition, :user, 'PUBLIC', 'ADMIN_GRANT', :key, 1, now())
                    """
                } else {
                    """
                    INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                    VALUES (:id, :definition, :user, :key, now())
                    """
                }
            db
                .sql(sql.trimIndent())
                .param("id", id)
                .param("definition", definition)
                .param("user", user)
                .param("key", newId())
                .update()
        }

        private fun cursor(id: UUID): String =
            Base64.getUrlEncoder().withoutPadding().encodeToString(id.toString().toByteArray(Charsets.US_ASCII))

        private fun get(
            path: String,
            token: String? = null,
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1$path"))
                    .header("traceparent", TRACEPARENT)
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private const val MAX_PAGES = 200
            private const val PREFIX = "e6000000-0000-7000-8000-"
            private const val TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

            private fun id(n: Int) = UUID.fromString("$PREFIX%012x".format(n))

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
