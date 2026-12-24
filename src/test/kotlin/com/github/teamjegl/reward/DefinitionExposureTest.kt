package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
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
 * A public catalog reveals only definitions that are ACTIVE, have a PUBLIC condition and are launched. Every other
 * definition is indistinguishable from an unknown ID in lists, page flags, cursors and unrouted detail paths, while
 * owners keep seeing what they earned.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DefinitionExposureTest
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
            val ownedPage: String,
        ) {
            BADGE("/badges", "badge_definition", "badge_award", "badge_id", "OwnedBadgePage"),
            TITLE("/titles", "title_definition", "title_award", "title_id", "OwnedTitlePage"),
        }

        /** Definition states other than "listed", each paired with an ID that sorts between listed ones. */
        private val unlisted =
            mapOf(
                "hidden" to State("ACTIVE", "HIDDEN", true),
                "inactive" to State("INACTIVE", "PUBLIC", true),
                "unlaunched" to State("ACTIVE", "PUBLIC", false),
                "hidden-inactive" to State("INACTIVE", "HIDDEN", true),
                "hidden-unlaunched" to State("ACTIVE", "HIDDEN", false),
                "inactive-unlaunched" to State("INACTIVE", "PUBLIC", false),
                "hidden-inactive-unlaunched" to State("INACTIVE", "HIDDEN", false),
            )

        data class Exposure(
            val status: Int,
            val headers: Map<String, List<String>>,
            val body: String,
        )

        data class State(
            val status: String,
            val conditionVisibility: String,
            val launchFlag: Boolean,
        )

        @AfterEach
        fun cleanUp() {
            created.forEach { (kind, ids) ->
                db.sql("DELETE FROM ${kind.awards} WHERE ${kind.awardColumn} IN (:ids)").param("ids", ids).update()
                db.sql("DELETE FROM ${kind.definitions} WHERE id IN (:ids)").param("ids", ids).update()
            }
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `new definitions default to a public condition and launched`(kind: Kind) {
            val id = id(0x01)
            define(kind, id, State("ACTIVE", "PUBLIC", true), explicit = false)
            val row =
                db
                    .sql("SELECT condition_visibility, launch_flag FROM ${kind.definitions} WHERE id = :id")
                    .param("id", id)
                    .query()
                    .singleRow()
            assertThat(row).containsEntry("condition_visibility", "PUBLIC").containsEntry("launch_flag", true)
            assertThat(listedIds(kind)).containsExactly(id)
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `public list, page flags and cursors reveal only listed definitions`(kind: Kind) {
            val listed = listOf(id(0x10), id(0x30), id(0x50))
            listed.forEach { define(kind, it, LISTED) }
            val before = snapshots(kind.path)

            val hidden =
                unlisted.values.mapIndexed { index, state ->
                    id(0x20 + index).also { define(kind, it, state) }
                } + listOf(id(0x01), id(0x60)).onEach { define(kind, it, unlisted.getValue("hidden")) }

            assertThat(listedIds(kind)).containsExactlyElementsOf(listed)
            assertThat(snapshots(kind.path)).isEqualTo(before)

            val valid = get("${kind.path}?limit=1&cursor=${cursor(listed[0])}")
            assertThat(valid.statusCode()).isEqualTo(200)
            assertThat(json.readTree(valid.body())["items"].single()[idField(kind)].asText())
                .isEqualTo(listed[1].toString())

            val unknown = get("${kind.path}?limit=1&cursor=${cursor(id(0x99))}")
            assertThat(unknown.statusCode()).isEqualTo(400)
            assertThat(json.readTree(unknown.body())["code"].asText()).isEqualTo("PAGINATION_CURSOR_INVALID")
            hidden.forEach { id ->
                val response = get("${kind.path}?limit=1&cursor=${cursor(id)}")
                assertThat(response.exposure()).describedAs(id.toString()).isEqualTo(unknown.exposure())
            }
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `a cursor becomes invalid like an unknown one once its definition stops being listed`(kind: Kind) {
            val first = id(0x10)
            define(kind, first, LISTED)
            define(kind, id(0x20), LISTED)
            val nextCursor = json.readTree(get("${kind.path}?limit=1").body())["nextCursor"].asText()
            val unknown = get("${kind.path}?limit=1&cursor=${cursor(id(0x99))}").exposure()

            unlisted.values.forEach { state ->
                update(kind, first, state)
                assertThat(get("${kind.path}?limit=1&cursor=$nextCursor").exposure())
                    .describedAs(state.toString())
                    .isEqualTo(unknown)
            }
            update(kind, first, LISTED)
            assertThat(get("${kind.path}?limit=1&cursor=$nextCursor").statusCode()).isEqualTo(200)
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `detail paths answer every unlisted definition exactly like an unknown ID`(kind: Kind) {
            define(kind, id(0x10), LISTED)
            val unknownId = id(0x99)
            val unknown = get("${kind.path}/$unknownId").exposure(unknownId)
            unlisted.values.forEachIndexed { index, state ->
                val id = id(0x20 + index)
                define(kind, id, state)
                assertThat(get("${kind.path}/$id").exposure(id)).describedAs(state.toString()).isEqualTo(unknown)
            }
        }

        @ParameterizedTest
        @EnumSource(Kind::class)
        fun `owners keep seeing earned definitions whatever their public listing`(kind: Kind) {
            val owner = newId()
            val token = MockIssuer.token(owner.toString(), "reward:read", user = true)
            val earned = (0 until unlisted.size + 1).map { id(0x10 + it) }
            earned.forEachIndexed { index, id ->
                define(kind, id, LISTED)
                award(kind, id(0x100 + index), id, owner)
            }
            val before = snapshots("${kind.path}/me", token)

            unlisted.values.forEachIndexed { index, state ->
                update(kind, earned[index + 1], state.copy(status = "ACTIVE"))
            }
            assertThat(snapshots("${kind.path}/me", token)).isEqualTo(before)

            unlisted.values.forEachIndexed { index, state -> update(kind, earned[index + 1], state) }
            val response = get("${kind.path}/me?limit=100", token)
            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations(kind.ownedPage, response.body())).isEmpty()
            val items = json.readTree(response.body())["items"]
            assertThat(items.map { it[idField(kind)].asText() }).containsExactlyElementsOf(earned.map(UUID::toString))
            assertThat(items.map { it["status"].asText() })
                .containsExactlyElementsOf(listOf("ACTIVE") + unlisted.values.map(State::status))
        }

        private fun listedIds(kind: Kind): List<UUID> =
            json
                .readTree(get("${kind.path}?limit=100").body())["items"]
                .map { UUID.fromString(it[idField(kind)].asText()) }
                .filter { it.toString().startsWith(PREFIX) }

        private fun idField(kind: Kind) = if (kind == Kind.BADGE) "badgeId" else "titleId"

        /** Every page of [path] at several page sizes, following cursors, as raw status and body pairs. */
        private fun snapshots(
            path: String,
            token: String? = null,
        ): Map<Int, List<Pair<Int, String>>> =
            listOf(1, 2, 3, 20).associateWith { limit ->
                buildList {
                    var cursor: String? = null
                    do {
                        val response = get("$path?limit=$limit" + (cursor?.let { "&cursor=$it" } ?: ""), token)
                        add(response.statusCode() to response.body())
                        cursor = json.readTree(response.body())["nextCursor"]?.takeUnless { it.isNull }?.asText()
                        check(response.statusCode() == 200 && size <= MAX_PAGES)
                    } while (cursor != null)
                }
            }

        /**
         * Status, headers other than Date, and body. Requests carry a fixed trace so bodies compare byte for byte; the
         * requested [pathId], echoed back in `instance`, is masked because it is the caller's own input.
         */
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
            explicit: Boolean = true,
        ) {
            val extra = if (kind == Kind.TITLE) ", text_style_key" to ", 'fake-style'" else "" to ""
            val (columns, values) =
                if (explicit) {
                    ", condition_visibility, launch_flag" to ", :visibility, :launched"
                } else {
                    "" to ""
                }
            var statement =
                db
                    .sql(
                        """
                        INSERT INTO ${kind.definitions} (id, status, names${extra.first}$columns)
                        VALUES (:id, :status, '{"en-US":"Fake"}'::jsonb${extra.second}$values)
                        """.trimIndent(),
                    ).param("id", id)
                    .param("status", state.status)
            if (explicit) {
                statement = statement.param("visibility", state.conditionVisibility).param("launched", state.launchFlag)
            }
            statement.update()
            created.getOrPut(kind, ::mutableListOf).add(id)
        }

        private fun update(
            kind: Kind,
            id: UUID,
            state: State,
        ) {
            db
                .sql(
                    """
                    UPDATE ${kind.definitions}
                    SET status = :status, condition_visibility = :visibility, launch_flag = :launched
                    WHERE id = :id
                    """.trimIndent(),
                ).param("id", id)
                .param("status", state.status)
                .param("visibility", state.conditionVisibility)
                .param("launched", state.launchFlag)
                .update()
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
            private const val PREFIX = "e5000000-0000-7000-8000-"
            private const val TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
            private val LISTED = State("ACTIVE", "PUBLIC", true)

            /** Fake ordered IDs in a range no other test uses. */
            private fun id(n: Int) = UUID.fromString("$PREFIX%012x".format(n))

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
