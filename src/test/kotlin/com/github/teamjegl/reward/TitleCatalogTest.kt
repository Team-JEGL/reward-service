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

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TitleCatalogTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()

        private val definitions = mutableListOf<UUID>()

        @AfterEach
        fun cleanUp() {
            if (definitions.isEmpty()) return
            db.sql("DELETE FROM title_award WHERE title_id IN (:ids)").param("ids", definitions).update()
            db.sql("DELETE FROM title_definition WHERE id IN (:ids)").param("ids", definitions).update()
        }

        @Test
        fun `public catalog pages active definitions and rejects the cursor of a deactivated title`() {
            val first = UUID.fromString("00000000-0000-0000-0000-000000000001")
            val inactive = UUID.fromString("00000000-0000-0000-0000-000000000002")
            val second = UUID.fromString("00000000-0000-0000-0000-000000000003")
            definition(first, "ACTIVE")
            definition(inactive, "INACTIVE")
            definition(second, "ACTIVE")

            val response = get("/titles?limit=1")
            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations("TitleDefinitionPage", response.body())).isEmpty()
            val page = json.readTree(response.body())
            val item = page["items"].single()
            assertThat(item["titleId"].asText()).isEqualTo(first.toString())
            assertThat(item["awardId"].isNull).isTrue()
            assertThat(item["themeKey"].isNull).isTrue()
            assertThat(item["ornamentKey"].isNull).isTrue()
            assertThat(item["appearanceVersion"].asInt()).isEqualTo(2)
            assertThat(item["names"]["ko-KR"].asText()).isEqualTo("별")
            assertThat(item["textStyleKey"].asText()).isEqualTo("title-star")
            assertThat(item["rarity"].asText()).isEqualTo("COMMON")
            assertThat(page["hasNext"].asBoolean()).isTrue()

            val continuation = get("/titles?limit=1&cursor=${page["nextCursor"].asText()}")
            assertThat(continuation.statusCode()).isEqualTo(200)
            val next = json.readTree(continuation.body())
            assertThat(next["items"].single()["titleId"].asText()).isEqualTo(second.toString())
            assertThat(next["hasNext"].asBoolean()).isFalse()
            assertThat(next["nextCursor"].isNull).isTrue()

            // A cursor on a definition that is no longer listed is rejected like an unknown one.
            db.sql("UPDATE title_definition SET status = 'INACTIVE' WHERE id = :id").param("id", first).update()
            assertInvalidCursor(get("/titles?limit=1&cursor=${page["nextCursor"].asText()}"))
        }

        @Test
        fun `public catalog rejects invalid limits and malformed or unknown cursors`() {
            assertThat(get("/titles?limit=0").statusCode()).isEqualTo(400)
            assertThat(get("/titles?limit=101").statusCode()).isEqualTo(400)
            val unknownId = newId().toString().toByteArray(Charsets.US_ASCII)
            val unknown = Base64.getUrlEncoder().withoutPadding().encodeToString(unknownId)
            assertInvalidCursor(get("/titles?cursor=bad"))
            assertInvalidCursor(get("/titles?cursor=$unknown"))
        }

        @Test
        fun `owned title pages retain inactive awards and scope the cursor to the owner`() {
            val user = newId()
            val stranger = newId()
            val inactive = newId()
            val active = newId()
            definition(inactive, "INACTIVE")
            definition(active, "ACTIVE")
            val first = UUID.fromString("00000000-0000-0000-0000-000000000011")
            val second = UUID.fromString("00000000-0000-0000-0000-000000000013")
            val foreign = UUID.fromString("00000000-0000-0000-0000-000000000012")
            award(first, inactive, user)
            award(second, active, user)
            award(foreign, inactive, stranger)
            val token = MockIssuer.token(user.toString(), "reward:read", user = true)
            val otherToken = MockIssuer.token(stranger.toString(), "reward:read", user = true)

            val response = get("/titles/me?limit=1", token)
            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations("OwnedTitlePage", response.body())).isEmpty()
            val page = json.readTree(response.body())
            val item = page["items"].single()
            assertThat(item["awardId"].asText()).isEqualTo(first.toString())
            assertThat(item["titleId"].asText()).isEqualTo(inactive.toString())
            assertThat(item["rarity"].asText()).isEqualTo("COMMON")
            assertThat(item["status"].asText()).isEqualTo("INACTIVE")
            assertThat(item["grantedAt"].asText()).endsWith("Z")
            assertThat(page["hasNext"].asBoolean()).isTrue()

            val path = "/titles/me?limit=1&cursor=${page["nextCursor"].asText()}"
            val continuation = get(path, token)
            assertThat(continuation.statusCode()).isEqualTo(200)
            val next = json.readTree(continuation.body())
            assertThat(next["items"].single()["awardId"].asText()).isEqualTo(second.toString())
            assertThat(next["hasNext"].asBoolean()).isFalse()
            assertThat(next["nextCursor"].isNull).isTrue()
            assertInvalidCursor(get(path, otherToken))
            assertInvalidCursor(get("/titles/me?cursor=bad", token))

            val empty = get("/titles/me", MockIssuer.token(newId().toString(), "reward:read", user = true))
            assertThat(empty.statusCode()).isEqualTo(200)
            assertThat(json.readTree(empty.body())["items"].isEmpty).isTrue()
        }

        @Test
        fun `owned catalog requires an authenticated user with reward read scope`() {
            assertThat(get("/titles/me").statusCode()).isEqualTo(401)
            val missingScope = get("/titles/me", MockIssuer.token(newId().toString(), "other:read", user = true))
            assertThat(missingScope.statusCode()).isEqualTo(403)
            assertThat(missingScope.body()).contains("AUTH_INSUFFICIENT_SCOPE")
            val service = get("/titles/me", MockIssuer.token("test-client", "reward:read"))
            assertThat(service.statusCode()).isEqualTo(403)
        }

        private fun assertInvalidCursor(response: HttpResponse<String>) {
            assertThat(response.statusCode()).isEqualTo(400)
            assertThat(response.body()).contains("PAGINATION_CURSOR_INVALID")
        }

        private fun definition(
            id: UUID,
            status: String,
        ) {
            db
                .sql(
                    """
                    INSERT INTO title_definition (id, status, appearance_version, names, text_style_key)
                    VALUES (:id, :status, 2, '{"ko-KR":"별","en-US":"Star"}'::jsonb, 'title-star')
                    """.trimIndent(),
                ).param("id", id)
                .param("status", status)
                .update()
            definitions.add(id)
        }

        private fun award(
            id: UUID,
            titleId: UUID,
            user: UUID,
        ) {
            db
                .sql(
                    """
                    INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                    VALUES (:id, :title, :user, :idempotencyKey, now())
                    """.trimIndent(),
                ).param("id", id)
                .param("title", titleId)
                .param("user", user)
                .param("idempotencyKey", newId())
                .update()
        }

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
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
