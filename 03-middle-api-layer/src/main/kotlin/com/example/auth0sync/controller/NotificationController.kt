package com.example.auth0sync.controller

import com.example.auth0sync.service.EmailGatewayService
import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotNull
import org.slf4j.LoggerFactory
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

// ─── Request / Response Models ────────────────────────────────────────────

data class ErrorDetail(
    @field:NotBlank(message = "userId must not be blank")
    val userId: String,

    @field:NotBlank(message = "email must not be blank")
    val email: String,

    @field:NotBlank(message = "errorCode must not be blank")
    val errorCode: String,

    @field:NotBlank(message = "message must not be blank")
    val message: String
)

data class EmailSummaryRequest(
    @field:NotNull
    @field:Min(value = 0, message = "totalSynced must be >= 0")
    val totalSynced: Int,

    @field:NotNull
    @field:Min(value = 0, message = "totalErrors must be >= 0")
    val totalErrors: Int,

    @field:NotNull
    @field:Min(value = 0, message = "durationSeconds must be >= 0")
    val durationSeconds: Long,

    @field:NotNull
    @field:Min(value = 0, message = "chunksProcessed must be >= 0")
    val chunksProcessed: Int,

    val errorDetails: List<ErrorDetail> = emptyList()
)

data class EmailSummaryResponse(
    val sent: Boolean,
    val logPath: String
)

// ─── Controller ───────────────────────────────────────────────────────────

@RestController
@RequestMapping("/api/v1")
class NotificationController(private val emailGatewayService: EmailGatewayService) {

    private val logger = LoggerFactory.getLogger(NotificationController::class.java)

    /**
     * POST /api/v1/notifications/email-summary
     * Accepts a sync run summary payload and generates an HTML email log entry.
     * No SMTP is used — the HTML is logged to console and appended to a local file.
     */
    @PostMapping("/notifications/email-summary")
    fun sendEmailSummary(
        @Valid @RequestBody request: EmailSummaryRequest
    ): ResponseEntity<EmailSummaryResponse> {
        logger.info(
            "Processing email summary: totalSynced={} totalErrors={} duration={}s chunks={}",
            request.totalSynced, request.totalErrors, request.durationSeconds, request.chunksProcessed
        )
        val logPath = emailGatewayService.sendSummary(request)
        val response = EmailSummaryResponse(sent = true, logPath = logPath)
        logger.info("Email summary written to log file: {}", logPath)
        return ResponseEntity.ok(response)
    }
}
