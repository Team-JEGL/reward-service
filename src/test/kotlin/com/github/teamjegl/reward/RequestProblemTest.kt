package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.adapter.Problems
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.ConversionNotSupportedException
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/** Request errors Spring used to answer itself keep their status now that [Problems] runs first. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RequestProblemTest
    @Autowired
    constructor(
        private val problems: Problems,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()

        @Test
        fun `a limit that is not a number is a 400 validation failure on list APIs`() {
            val reader = MockIssuer.token(newId().toString(), "reward:read", user = true)
            listOf(
                "/badges" to null,
                "/titles" to null,
                "/badges/me" to reader,
                "/titles/me" to reader,
                "/experience-ledger-entries" to reader,
                "/point-ledger-entries" to reader,
            ).forEach { (path, token) ->
                val response = send(get("$path?limit=abc", token))
                assertThat(response.statusCode()).describedAs(path).isEqualTo(400)
                assertValidationFailure(response, path)
            }
        }

        @Test
        fun `an unreadable debit body is a 400 validation failure`() {
            val service = MockIssuer.token("test-client", "reward.point:debit")
            val request =
                builder("/point-debits", service)
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", newId().toString())
                    .POST(HttpRequest.BodyPublishers.ofString("{not json"))
            val response = send(request)
            assertThat(response.statusCode()).isEqualTo(400)
            assertValidationFailure(response, "/point-debits")
        }

        @Test
        fun `a value with no converter stays a 500 internal error`() {
            val request = MockHttpServletRequest("GET", "/api/v1/badges")
            val response = MockHttpServletResponse()
            val failure = ConversionNotSupportedException("abc", Int::class.java, null)
            problems.handle(failure, request, response)
            assertThat(response.status).isEqualTo(500)
            assertThat(json.readTree(response.contentAsString)["code"].asText()).isEqualTo("INTERNAL_ERROR")
        }

        private fun assertValidationFailure(
            response: HttpResponse<String>,
            path: String,
        ) {
            val body = json.readTree(response.body())
            assertThat(response.headers().firstValue("Content-Type")).hasValue("application/problem+json")
            assertThat(body["code"].asText()).describedAs(path).isEqualTo("VALIDATION_FAILED")
            assertThat(body["status"].asInt()).isEqualTo(400)
            assertThat(body["traceId"].asText()).isEqualTo(TRACE_ID)
            assertThat(body["instance"].asText()).isEqualTo("/api/v1$path")
        }

        private fun get(
            path: String,
            token: String?,
        ) = builder(path, token).GET()

        private fun builder(
            path: String,
            token: String?,
        ): HttpRequest.Builder =
            HttpRequest
                .newBuilder(URI("http://localhost:$port/api/v1$path"))
                .header("traceparent", "00-$TRACE_ID-b7ad6b7169203331-01")
                .timeout(Duration.ofSeconds(10))
                .apply { token?.let { header("Authorization", "Bearer $it") } }

        private fun send(request: HttpRequest.Builder): HttpResponse<String> =
            http.send(request.build(), HttpResponse.BodyHandlers.ofString())

        companion object {
            private const val TRACE_ID = "0af7651916cd43dd8448eb211c80319c"

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
