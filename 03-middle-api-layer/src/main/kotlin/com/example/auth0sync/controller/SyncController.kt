package com.example.auth0sync.controller

import com.example.auth0sync.service.Auth0Service
import com.example.auth0sync.service.JobErrorRecord
import jakarta.validation.Valid
import jakarta.validation.constraints.NotEmpty
import org.slf4j.LoggerFactory
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

// ─── Request / Response Models ────────────────────────────────────────────

data class SyncIncrementalRequest(
    @field:NotEmpty(message = "users list must not be empty")
    val users: List<Map<String, Any>>
)

data class SyncIncrementalResponse(
    val jobId: String,
    val status: String,
    val totalRecords: Int
)

data class JobStatusResponse(
    val jobId: String,
    val status: String,
    val summary: JobStatusSummaryDto
)

data class JobStatusSummaryDto(
    val total: Int,
    val processed: Int,
    val failed: Int
)

data class JobErrorResponse(
    val userId: String,
    val email: String,
    val errorCode: String,
    val message: String
)

// ─── Controller ───────────────────────────────────────────────────────────

@RestController
@RequestMapping("/api/v1")
class SyncController(private val auth0Service: Auth0Service) {

    private val logger = LoggerFactory.getLogger(SyncController::class.java)

    /**
     * POST /api/v1/users/sync-incremental
     * Accepts a JSON array of user records and submits a bulk import job to Auth0.
     */
    @PostMapping("/users/sync-incremental")
    fun syncIncremental(
        @Valid @RequestBody request: SyncIncrementalRequest
    ): ResponseEntity<SyncIncrementalResponse> {
        logger.info("Received sync-incremental request with {} users", request.users.size)
        val result = auth0Service.submitBulkImport(request.users)
        val response = SyncIncrementalResponse(
            jobId = result.jobId,
            status = result.status,
            totalRecords = result.totalRecords
        )
        logger.info("Sync-incremental job submitted: jobId={} status={}", result.jobId, result.status)
        return ResponseEntity.accepted().body(response)
    }

    /**
     * GET /api/v1/jobs/{jobId}/status
     * Polls the status of a running import or export job.
     */
    @GetMapping("/jobs/{jobId}/status")
    fun getJobStatus(@PathVariable jobId: String): ResponseEntity<JobStatusResponse> {
        logger.debug("Polling job status for jobId={}", jobId)
        val result = auth0Service.getJobStatus(jobId)
        val response = JobStatusResponse(
            jobId = result.jobId,
            status = result.status,
            summary = JobStatusSummaryDto(
                total = result.summary.total,
                processed = result.summary.processed,
                failed = result.summary.failed
            )
        )
        return ResponseEntity.ok(response)
    }

    /**
     * GET /api/v1/jobs/{jobId}/errors
     * Retrieves the list of failed records for a completed import job.
     */
    @GetMapping("/jobs/{jobId}/errors")
    fun getJobErrors(@PathVariable jobId: String): ResponseEntity<List<JobErrorResponse>> {
        logger.debug("Fetching errors for jobId={}", jobId)
        val errors: List<JobErrorRecord> = auth0Service.getJobErrors(jobId)
        val response = errors.map { err ->
            JobErrorResponse(
                userId = err.userId,
                email = err.email,
                errorCode = err.errorCode,
                message = err.message
            )
        }
        logger.info("Returning {} error records for jobId={}", response.size, jobId)
        return ResponseEntity.ok(response)
    }
}
