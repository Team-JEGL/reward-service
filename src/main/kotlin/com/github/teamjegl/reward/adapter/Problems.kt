package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.domain.RewardFailure
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.ErrorResponse
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import tools.jackson.databind.ObjectMapper
import java.util.Locale
import java.util.UUID

@RestControllerAdvice
class Problems(
    private val mapper: ObjectMapper,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(Exception::class)
    fun handle(failure: Exception, request: HttpServletRequest, response: HttpServletResponse) {
        val code = (failure as? RewardFailure)?.code
        val status =
            when (code) {
                "VALIDATION_FAILED", "PAGINATION_CURSOR_INVALID" -> 400
                "IDEMPOTENCY_KEY_MISMATCH" -> 422
                null -> (failure as? ErrorResponse)?.statusCode?.value() ?:
                    if (failure is org.springframework.http.converter.HttpMessageNotReadableException) 400 else 500
                else -> 409
            }
        val problemCode =
            code ?: when (status) {
                400 -> "VALIDATION_FAILED"
                404 -> "RESOURCE_NOT_FOUND"
                405 -> "METHOD_NOT_ALLOWED"
                415 -> "UNSUPPORTED_MEDIA_TYPE"
                else -> if (status >= 500) "INTERNAL_ERROR" else "REQUEST_REJECTED"
            }
        if (failure is ErrorResponse) {
            failure.headers.forEach { (name, values) -> values.forEach { response.addHeader(name, it) } }
        }
        write(request, response, status, problemCode)
    }

    fun write(request: HttpServletRequest, response: HttpServletResponse, status: Int, code: String) {
        val traceId =
            request.getHeader("traceparent")
                ?.takeIf { it.matches(traceparent) }
                ?.substring(3, 35)
                ?.takeUnless { it.all { digit -> digit == '0' } }
                ?: UUID.randomUUID().toString().replace("-", "")
        val slug = code.lowercase(Locale.ROOT).replace('_', '-')
        logger.atLevel(if (status >= 500) org.slf4j.event.Level.ERROR else org.slf4j.event.Level.DEBUG)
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

    private companion object {
        val traceparent = Regex("00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}")
    }
}
