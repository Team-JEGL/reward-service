package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.BadgeAwardNotFound
import com.github.teamjegl.reward.application.BadgeRevocationDisabled
import com.github.teamjegl.reward.application.BadgeRevocationMismatch
import com.github.teamjegl.reward.application.TitleAwardNotFound
import com.github.teamjegl.reward.application.TitleRevocationDisabled
import com.github.teamjegl.reward.application.TitleRevocationMismatch
import com.github.teamjegl.reward.domain.RewardFailure
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.slf4j.event.Level
import org.springframework.beans.ConversionNotSupportedException
import org.springframework.beans.TypeMismatchException
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.ErrorResponse
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import tools.jackson.databind.ObjectMapper
import java.util.Locale
import java.util.UUID

/**
 * Runs before Spring's built-in problem details handler so every error carries the platform `code`. Spring answers
 * most request errors through [ErrorResponse]; the rest keep its status here: a parameter that cannot be converted
 * (`?limit=abc`) and an unreadable body are 400, a missing converter stays 500.
 */
@RestControllerAdvice
@Order(Ordered.HIGHEST_PRECEDENCE)
class Problems(
    private val mapper: ObjectMapper,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(Exception::class)
    fun handle(
        failure: Exception,
        request: HttpServletRequest,
        response: HttpServletResponse,
    ) {
        val problem =
            when (failure) {
                is RewardFailure -> {
                    Problem(rewardStatus(failure.code), failure.code)
                }

                is BadgeRevocationDisabled -> {
                    Problem(HttpStatus.SERVICE_UNAVAILABLE.value(), "BADGE_REVOCATION_DISABLED")
                }

                is BadgeAwardNotFound -> {
                    Problem(HttpStatus.NOT_FOUND.value(), "BADGE_AWARD_NOT_FOUND")
                }

                is TitleRevocationDisabled -> {
                    Problem(HttpStatus.SERVICE_UNAVAILABLE.value(), "TITLE_REVOCATION_DISABLED")
                }

                is TitleAwardNotFound -> {
                    Problem(HttpStatus.NOT_FOUND.value(), "TITLE_AWARD_NOT_FOUND")
                }

                is BadgeRevocationMismatch, is TitleRevocationMismatch -> {
                    Problem(HttpStatus.UNPROCESSABLE_CONTENT.value(), "IDEMPOTENCY_KEY_MISMATCH")
                }

                is ConversionNotSupportedException -> {
                    Problem(500, "INTERNAL_ERROR")
                }

                is TypeMismatchException, is HttpMessageNotReadableException -> {
                    Problem(400, "VALIDATION_FAILED")
                }

                is ErrorResponse -> {
                    failure.headers.forEach { name, values -> values.forEach { response.addHeader(name, it) } }
                    val status = failure.statusCode.value()
                    Problem(status, requestCodes[status] ?: "REQUEST_REJECTED")
                }

                else -> {
                    Problem(500, "INTERNAL_ERROR")
                }
            }
        write(request, response, problem.status, problem.code)
    }

    private fun rewardStatus(code: String) =
        when (code) {
            "VALIDATION_FAILED", "PAGINATION_CURSOR_INVALID" -> 400
            "IDEMPOTENCY_KEY_MISMATCH" -> 422
            "REWARD_LEVEL_POLICY_UNCONFIGURED" -> HttpStatus.SERVICE_UNAVAILABLE.value()
            else -> 409
        }

    fun write(
        request: HttpServletRequest,
        response: HttpServletResponse,
        status: Int,
        code: String,
    ) {
        val traceId =
            request
                .getHeader("traceparent")
                ?.takeIf { it.matches(traceparent) }
                ?.substring(3, 35)
                ?.takeUnless { it.all { digit -> digit == '0' } }
                ?: UUID.randomUUID().toString().replace("-", "")
        val slug = code.lowercase(Locale.ROOT).replace('_', '-')
        logger
            .atLevel(if (status >= 500) Level.ERROR else Level.DEBUG)
            .log("Reward response status={} code={} traceId={}", status, code, traceId)
        response.status = status
        response.contentType = MediaType.APPLICATION_PROBLEM_JSON_VALUE
        mapper.writeValue(
            response.outputStream,
            mapOf(
                "type" to "urn:team-jegl:problem:$slug",
                "title" to (HttpStatus.resolve(status)?.reasonPhrase ?: "Request failed"),
                "status" to status,
                "instance" to request.requestURI,
                "code" to code,
                "traceId" to traceId,
            ),
        )
    }

    private data class Problem(
        val status: Int,
        val code: String,
    )

    private companion object {
        val traceparent = Regex("00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}")
        val requestCodes =
            mapOf(
                400 to "VALIDATION_FAILED",
                404 to "RESOURCE_NOT_FOUND",
                405 to "METHOD_NOT_ALLOWED",
                415 to "UNSUPPORTED_MEDIA_TYPE",
            )
    }
}
