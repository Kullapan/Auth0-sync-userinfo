package com.example.auth0sync.controller

import com.example.auth0sync.service.Auth0Service
import org.slf4j.LoggerFactory
import org.springframework.core.io.InputStreamResource
import org.springframework.core.io.Resource
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import java.time.Instant

// ─── Response Models ──────────────────────────────────────────────────────

data class ExportSnapshotResponse(
    val jobId: String,
    val status: String,
    val message: String
)

data class DownloadLinkResponse(
    val jobId: String,
    val downloadUrl: String,
    val expiresAt: Instant
)

// ─── Controller ───────────────────────────────────────────────────────────

@RestController
@RequestMapping("/api/v1")
class ExportController(private val auth0Service: Auth0Service) {

    private val logger = LoggerFactory.getLogger(ExportController::class.java)

    /**
     * GET /api/v1/users/export-snapshot
     * Triggers a full user export job in Auth0 (or mock simulation).
     * The caller should then poll GET /api/v1/jobs/{jobId}/status until completed.
     */
    @GetMapping("/users/export-snapshot")
    fun exportSnapshot(): ResponseEntity<ExportSnapshotResponse> {
        logger.info("Triggering Auth0 user export snapshot")
        val result = auth0Service.triggerExport()
        val response = ExportSnapshotResponse(
            jobId = result.jobId,
            status = result.status,
            message = result.message
        )
        logger.info("Export snapshot job triggered: jobId={} status={}", result.jobId, result.status)
        return ResponseEntity.accepted().body(response)
    }

    /**
     * GET /api/v1/jobs/{jobId}/download-link
     * Requests a fresh 60-second TTL download link for a completed export job.
     * Per architecture rules, this must be called immediately before streaming the file.
     */
    @GetMapping("/jobs/{jobId}/download-link")
    fun getDownloadLink(@PathVariable jobId: String): ResponseEntity<DownloadLinkResponse> {
        logger.info("Requesting fresh download link for jobId={}", jobId)
        val result = auth0Service.getFreshDownloadLink(jobId)
        val response = DownloadLinkResponse(
            jobId = result.jobId,
            downloadUrl = result.downloadUrl,
            expiresAt = result.expiresAt
        )
        logger.info(
            "Download link issued for jobId={}: expiresAt={}",
            result.jobId, result.expiresAt
        )
        return ResponseEntity.ok(response)
    }

    /**
     * GET /api/v1/jobs/{jobId}/download
     * Downloads and streams the user export snapshot directly back to the client.
     */
    @GetMapping("/jobs/{jobId}/download", produces = [MediaType.APPLICATION_OCTET_STREAM_VALUE])
    fun downloadExport(@PathVariable jobId: String): ResponseEntity<Resource> {
        logger.info("Streaming download for jobId={}", jobId)
        val stream = auth0Service.downloadExportStream(jobId)
        val resource = InputStreamResource(stream)
        
        return ResponseEntity.ok()
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"users-export-$jobId.json.gz\"")
            .body(resource)
    }
}
