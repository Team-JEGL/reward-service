package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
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
 * Entries a viewer may not see (inactive definitions and other users' awards, hidden or not) must be filtered
 * before paging. A viewer's pages, cursors and hasNext flags stay identical when such entries are added, including
 * when they sort before, between or after the visible entries.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CatalogViewerFilterTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()
        private val badges = mutableListOf<UUID>()
        private val titles = mutableListOf<UUID>()

        @AfterEach
        fun cleanUp() {
            if (badges.isNotEmpty()) {
                db.sql("DELETE FROM badge_award WHERE badge_id IN (:ids)").param("ids", badges).update()
                db.sql("DELETE FROM badge_definition WHERE id IN (:ids)").param("ids", badges).update()
            }
            if (titles.isNotEmpty()) {
                db.sql("DELETE FROM title_award WHERE title_id IN (:ids)").param("ids", titles).update()
                db.sql("DELETE FROM title_definition WHERE id IN (:ids)").param("ids", titles).update()
            }
        }

        @Test
        fun `public badge catalog is unchanged by inactive definitions and hidden awards`() {
            val visible = listOf(id(0x10), id(0x30), id(0x50))
            visible.forEach { badge(it, "ACTIVE") }
            val before = snapshots("/badges")

            listOf(id(0x01), id(0x20), id(0x40), id(0x60), LAST).forEach { badge(it, "INACTIVE") }
            badgeAward(newId(), visible.first(), newId(), "HIDDEN")
            val implicit = id(0x70)
            badges.add(implicit)
            badgeAward(newId(), implicit, newId(), "HIDDEN")

            assertThat(snapshots("/badges")).isEqualTo(before)
            assertThat(get("/badges?cursor=${cursor(id(0x20))}").outcome())
                .isEqualTo(get("/badges?cursor=${cursor(id(0x21))}").outcome())
        }

        @Test
        fun `owned badge pages are unchanged by other users' hidden awards and keep the owner's view`() {
            val owner = newId()
            val unawarded = newId()
            val other = newId()
            val shown = id(0x10)
            val hidden = id(0x20)
            badge(shown, "ACTIVE")
            badge(hidden, "INACTIVE")
            badgeAward(id(0x110), shown, owner, "PUBLIC")
            badgeAward(id(0x130), hidden, owner, "HIDDEN")
            val ownerToken = token(owner)
            val unawardedToken = token(unawarded)
            val ownerBefore = snapshots("/badges/me", ownerToken)
            val unawardedBefore = snapshots("/badges/me", unawardedToken)

            listOf(id(0x100), id(0x120), id(0x140)).forEach { badgeAward(it, hidden, other, "HIDDEN") }
            badgeAward(LAST, shown, other, "HIDDEN")

            assertThat(snapshots("/badges/me", ownerToken)).isEqualTo(ownerBefore)
            assertThat(snapshots("/badges/me", unawardedToken)).isEqualTo(unawardedBefore)
            assertThat(items(get("/badges/me", unawardedToken))).isEmpty()
            val owned = items(get("/badges/me", ownerToken))
            assertThat(owned.map { it["visibility"] }).containsExactly("PUBLIC", "HIDDEN")
            assertThat(owned.map { it["status"] }).containsExactly("ACTIVE", "INACTIVE")
            assertThat(get("/badges/me?cursor=${cursor(id(0x120))}", ownerToken).outcome())
                .isEqualTo(get("/badges/me?cursor=${cursor(id(0x121))}", ownerToken).outcome())
        }

        @Test
        fun `public title catalog is unchanged by inactive definitions and awards`() {
            val visible = listOf(id(0x10), id(0x30), id(0x50))
            visible.forEach { title(it, "ACTIVE") }
            val before = snapshots("/titles")

            listOf(id(0x01), id(0x20), id(0x40), id(0x60), LAST).forEach { title(it, "INACTIVE") }
            titleAward(newId(), id(0x20), newId())
            titleAward(newId(), visible.first(), newId())

            assertThat(snapshots("/titles")).isEqualTo(before)
        }

        @Test
        fun `owned title pages are unchanged by other users' awards and keep the owner's view`() {
            val owner = newId()
            val unawarded = newId()
            val shown = id(0x10)
            val hidden = id(0x20)
            title(shown, "ACTIVE")
            title(hidden, "INACTIVE")
            titleAward(id(0x110), shown, owner)
            titleAward(id(0x130), hidden, owner)
            val ownerToken = token(owner)
            val unawardedToken = token(unawarded)
            val ownerBefore = snapshots("/titles/me", ownerToken)
            val unawardedBefore = snapshots("/titles/me", unawardedToken)

            titleAward(id(0x100), hidden, newId())
            titleAward(id(0x120), hidden, newId())
            titleAward(LAST, shown, newId())

            assertThat(snapshots("/titles/me", ownerToken)).isEqualTo(ownerBefore)
            assertThat(snapshots("/titles/me", unawardedToken)).isEqualTo(unawardedBefore)
            assertThat(items(get("/titles/me", unawardedToken))).isEmpty()
            assertThat(items(get("/titles/me", ownerToken)).map { it["status"] }).containsExactly("ACTIVE", "INACTIVE")
            assertThat(get("/titles/me?cursor=${cursor(id(0x120))}", ownerToken).outcome())
                .isEqualTo(get("/titles/me?cursor=${cursor(id(0x121))}", ownerToken).outcome())
        }

        /** Every page of [path] at several page sizes, following cursors, as raw status and body pairs. */
        private fun snapshots(
            path: String,
            token: String? = null,
        ): Map<Int, List<Pair<Int, String>>> =
            listOf(1, 2, 3, 20).associateWith { limit ->
                buildList {
                    var cursor: String? = null
                    do {
                        val query = "$path?limit=$limit" + (cursor?.let { "&cursor=$it" } ?: "")
                        val response = get(query, token)
                        add(response.statusCode() to response.body())
                        val page = json.readTree(response.body())
                        cursor = page["nextCursor"]?.takeUnless { it.isNull }?.asText()
                        check(response.statusCode() == 200 && size <= MAX_PAGES)
                    } while (cursor != null)
                }
            }

        private fun items(response: HttpResponse<String>): List<Map<String, String>> =
            json.readTree(response.body())["items"].map { item ->
                listOf("visibility", "status").mapNotNull { key -> item[key]?.let { key to it.asText() } }.toMap()
            }

        /** Status and problem code, so a cursor on an unseen entry can be compared with an unknown one. */
        private fun HttpResponse<String>.outcome() = statusCode() to json.readTree(body()).path("code").asText()

        private fun badge(
            id: UUID,
            status: String,
        ) {
            db
                .sql(
                    """
                    INSERT INTO badge_definition (id, status, names) VALUES (:id, :status, '{"en-US":"Fake"}'::jsonb)
                    """.trimIndent(),
                ).param("id", id)
                .param("status", status)
                .update()
            badges.add(id)
        }

        private fun badgeAward(
            id: UUID,
            badgeId: UUID,
            user: UUID,
            visibility: String,
        ) {
            db
                .sql("INSERT INTO badge_definition (id) VALUES (:badge) ON CONFLICT DO NOTHING")
                .param("badge", badgeId)
                .update()
            db
                .sql(
                    """
                    INSERT INTO badge_award (id, badge_id, user_id, visibility, source_type, source_id, award_sequence, granted_at)
                    VALUES (:id, :badge, :user, :visibility, 'ADMIN_GRANT', :source,
                        (SELECT count(*) + 1 FROM badge_award WHERE user_id = :user AND badge_id = :badge), now())
                    """.trimIndent(),
                ).param("id", id)
                .param("badge", badgeId)
                .param("user", user)
                .param("visibility", visibility)
                .param("source", newId())
                .update()
        }

        private fun title(
            id: UUID,
            status: String,
        ) {
            db
                .sql(
                    """
                    INSERT INTO title_definition (id, status, names, text_style_key)
                    VALUES (:id, :status, '{"en-US":"Fake"}'::jsonb, 'fake-style')
                    """.trimIndent(),
                ).param("id", id)
                .param("status", status)
                .update()
            titles.add(id)
        }

        private fun titleAward(
            id: UUID,
            titleId: UUID,
            user: UUID,
        ) {
            db
                .sql(
                    """
                    INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                    VALUES (:id, :title, :user, :key, now())
                    """.trimIndent(),
                ).param("id", id)
                .param("title", titleId)
                .param("user", user)
                .param("key", newId())
                .update()
        }

        private fun token(user: UUID) = MockIssuer.token(user.toString(), "reward:read", user = true)

        private fun cursor(id: UUID): String =
            Base64.getUrlEncoder().withoutPadding().encodeToString(id.toString().toByteArray(Charsets.US_ASCII))

        private fun get(
            path: String,
            token: String? = null,
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1$path"))
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private const val MAX_PAGES = 200
            private val LAST = UUID.fromString("ffffffff-ffff-7fff-bfff-ffffffffffff")

            /** Fake ordered IDs in a range no other test uses. */
            private fun id(n: Int) = UUID.fromString("f0000000-0000-7000-8000-%012x".format(n))

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
