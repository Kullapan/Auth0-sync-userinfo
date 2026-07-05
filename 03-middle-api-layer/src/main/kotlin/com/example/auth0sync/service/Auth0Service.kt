package com.example.auth0sync.service

import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.core.io.ByteArrayResource
import org.springframework.http.*
import org.springframework.stereotype.Service
import org.springframework.util.LinkedMultiValueMap
import org.springframework.web.client.RestTemplate
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.net.URL
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPOutputStream
import kotlin.math.min
import kotlin.math.roundToInt

// ─── Domain models shared across service and controllers ───────────────────

data class JobRecord(
    val jobId: String,
    val type: JobType,
    val totalRecords: Int,
    var processed: Int = 0,
    var failed: Int = 0,
    var status: String = "queued",
    val errors: MutableList<JobErrorRecord> = mutableListOf(),
    val pollCount: AtomicInteger = AtomicInteger(0),
    val createdAt: Instant = Instant.now()
)

enum class JobType { IMPORT, EXPORT }

data class JobErrorRecord(
    val userId: String,
    val email: String,
    val errorCode: String,
    val message: String
)

data class BulkImportResult(
    val jobId: String,
    val status: String,
    val totalRecords: Int
)

data class JobStatusResult(
    val jobId: String,
    val status: String,
    val summary: JobStatusSummary
)

data class JobStatusSummary(
    val total: Int,
    val processed: Int,
    val failed: Int
)

data class ExportResult(
    val jobId: String,
    val status: String,
    val message: String
)

data class DownloadLinkResult(
    val jobId: String,
    val downloadUrl: String,
    val expiresAt: Instant
)

// ─── Token Cache ────────────────────────────────────────────────────────────

data class TokenCache(val token: String, val expiresAt: Instant)

// ─── Service ────────────────────────────────────────────────────────────────

@Service
class Auth0Service(
    @Value("\${mock.auth0}") val isMockMode: Boolean,
    @Value("\${auth0.domain}") private val auth0Domain: String,
    @Value("\${auth0.client-id}") private val clientId: String,
    @Value("\${auth0.client-secret}") private val clientSecret: String,
    @Value("\${auth0.audience}") private val audience: String,
    @Value("\${auth0.management-api-base-url}") private val managementApiBaseUrl: String
) {
    private val logger = LoggerFactory.getLogger(Auth0Service::class.java)
    private val restTemplate = RestTemplate()
    private val objectMapper = ObjectMapper()

    // In-memory token cache
    private var tokenCache: TokenCache? = null

    // In-memory job store for mock mode
    private val jobStore: ConcurrentHashMap<String, JobRecord> = ConcurrentHashMap()

    // ── Token Management ──────────────────────────────────────────────────

    fun getManagementToken(): String {
        if (isMockMode) {
            logger.debug("MOCK mode: returning synthetic management token")
            return "mock_mgmt_token_${UUID.randomUUID()}"
        }

        val cached = tokenCache
        if (cached != null && Instant.now().isBefore(cached.expiresAt.minusSeconds(30))) {
            logger.debug("Returning cached Auth0 management token (expires at {})", cached.expiresAt)
            return cached.token
        }

        logger.info("Fetching new Auth0 management API token from domain: {}", auth0Domain)
        val url = "https://$auth0Domain/oauth/token"
        val headers = HttpHeaders().apply { contentType = MediaType.APPLICATION_JSON }
        val body = mapOf(
            "grant_type" to "client_credentials",
            "client_id" to clientId,
            "client_secret" to clientSecret,
            "audience" to audience
        )
        val response = restTemplate.postForObject(url, HttpEntity(body, headers), Map::class.java)
            ?: throw IllegalStateException("Empty response from Auth0 token endpoint")

        val token = response["access_token"] as? String
            ?: throw IllegalStateException("No access_token in Auth0 token response")
        val expiresIn = (response["expires_in"] as? Number)?.toLong() ?: 86400L

        tokenCache = TokenCache(token, Instant.now().plusSeconds(expiresIn))
        logger.info("Auth0 management token cached. Expires in {}s", expiresIn)
        return token
    }

    // ── Bulk Import ───────────────────────────────────────────────────────

    fun submitBulkImport(users: List<Map<String, Any>>): BulkImportResult {
        return if (isMockMode) mockSubmitBulkImport(users) else realSubmitBulkImport(users)
    }

    private fun mockSubmitBulkImport(users: List<Map<String, Any>>): BulkImportResult {
        val jobId = "mock-import-${UUID.randomUUID()}"
        val total = users.size
        val errorCount = (total * 0.02).roundToInt().coerceAtLeast(0)
        val successCount = total - errorCount

        val errorRecords = users.takeLast(errorCount).map { u ->
            JobErrorRecord(
                userId = u["user_id"]?.toString() ?: "unknown-${UUID.randomUUID()}",
                email = u["email"]?.toString() ?: "unknown@example.com",
                errorCode = "ERR_DUPLICATE_EMAIL",
                message = "User already exists with this email address in the connection."
            )
        }

        val job = JobRecord(
            jobId = jobId,
            type = JobType.IMPORT,
            totalRecords = total,
            processed = 0,
            failed = 0,
            status = "queued",
            errors = errorRecords.toMutableList()
        )
        jobStore[jobId] = job

        logger.info("MOCK: Created import job {} with {} records ({} simulated errors)", jobId, total, errorCount)
        return BulkImportResult(jobId = jobId, status = "queued", totalRecords = total)
    }

    private fun realSubmitBulkImport(users: List<Map<String, Any>>): BulkImportResult {
        val token = getManagementToken()
        val url = "$managementApiBaseUrl/api/v2/jobs/users-imports"

        // Build NDJSON payload
        val ndjson = users.joinToString("\n") { user -> objectMapper.writeValueAsString(user) }
        val jsonBytes = ndjson.toByteArray(Charsets.UTF_8)

        val headers = HttpHeaders().apply {
            setBearerAuth(token)
            contentType = MediaType.MULTIPART_FORM_DATA
        }

        val usersResource = object : ByteArrayResource(jsonBytes) {
            override fun getFilename(): String = "users.json"
        }

        val body = LinkedMultiValueMap<String, Any>()
        body.add("users", usersResource)
        body.add("connection_id", "con_default")
        body.add("upsert", "true")
        body.add("send_completion_email", "false")

        val response = restTemplate.postForObject(
            url, HttpEntity(body, headers), Map::class.java
        ) ?: throw IllegalStateException("Empty response from Auth0 bulk import endpoint")

        val jobId = response["id"]?.toString() ?: throw IllegalStateException("No job id in Auth0 import response")
        val status = response["status"]?.toString() ?: "pending"
        logger.info("REAL: Auth0 import job created: {} status={}", jobId, status)

        return BulkImportResult(jobId = jobId, status = status, totalRecords = users.size)
    }

    // ── Job Status ────────────────────────────────────────────────────────

    fun getJobStatus(jobId: String): JobStatusResult {
        return if (isMockMode) mockGetJobStatus(jobId) else realGetJobStatus(jobId)
    }

    private fun mockGetJobStatus(jobId: String): JobStatusResult {
        val job = jobStore[jobId]
            ?: return JobStatusResult(
                jobId = jobId,
                status = "not_found",
                summary = JobStatusSummary(total = 0, processed = 0, failed = 0)
            )

        val polls = job.pollCount.incrementAndGet()
        val progressPct = min(polls * 10, 100)

        when {
            progressPct < 100 -> {
                job.status = "processing"
                job.processed = (job.totalRecords * progressPct / 100.0).roundToInt()
                job.failed = 0
            }
            else -> {
                job.status = "completed"
                job.failed = job.errors.size
                job.processed = job.totalRecords - job.failed
            }
        }

        logger.debug("MOCK: Job {} status={} processed={}/{}", jobId, job.status, job.processed, job.totalRecords)
        return JobStatusResult(
            jobId = jobId,
            status = job.status,
            summary = JobStatusSummary(total = job.totalRecords, processed = job.processed, failed = job.failed)
        )
    }

    private fun realGetJobStatus(jobId: String): JobStatusResult {
        val token = getManagementToken()
        val url = "$managementApiBaseUrl/api/v2/jobs/$jobId"
        val headers = HttpHeaders().apply { setBearerAuth(token) }

        val response = restTemplate.exchange(url, HttpMethod.GET, HttpEntity<Void>(headers), Map::class.java)
        val body = response.body ?: throw IllegalStateException("Empty response from Auth0 job status endpoint")

        val status = body["status"]?.toString() ?: "unknown"
        val summary = body["summary"] as? Map<*, *>
        val total = (summary?.get("total") as? Number)?.toInt() ?: 0
        val processed = (summary?.get("inserted") as? Number)?.toInt()
            ?: (summary?.get("updated") as? Number)?.toInt() ?: 0
        val failed = (summary?.get("failed") as? Number)?.toInt() ?: 0

        logger.debug("REAL: Job {} status={} processed={}/{}", jobId, status, processed, total)
        return JobStatusResult(
            jobId = jobId,
            status = status,
            summary = JobStatusSummary(total = total, processed = processed, failed = failed)
        )
    }

    // ── Job Errors ────────────────────────────────────────────────────────

    fun getJobErrors(jobId: String): List<JobErrorRecord> {
        return if (isMockMode) mockGetJobErrors(jobId) else realGetJobErrors(jobId)
    }

    private fun mockGetJobErrors(jobId: String): List<JobErrorRecord> {
        val job = jobStore[jobId] ?: return emptyList()
        logger.debug("MOCK: Returning {} errors for job {}", job.errors.size, jobId)
        return job.errors.toList()
    }

    private fun realGetJobErrors(jobId: String): List<JobErrorRecord> {
        val token = getManagementToken()
        val url = "$managementApiBaseUrl/api/v2/jobs/$jobId/errors"
        val headers = HttpHeaders().apply { setBearerAuth(token) }

        val response = restTemplate.exchange(
            url, HttpMethod.GET, HttpEntity<Void>(headers),
            List::class.java
        )
        val rawErrors = response.body as? List<Map<*, *>> ?: emptyList()

        return rawErrors.map { e ->
            JobErrorRecord(
                userId = e["user"]?.let { (it as? Map<*, *>)?.get("user_id")?.toString() } ?: "unknown",
                email = e["user"]?.let { (it as? Map<*, *>)?.get("email")?.toString() } ?: "unknown",
                errorCode = e["code"]?.toString() ?: "UNKNOWN_ERROR",
                message = e["message"]?.toString() ?: "No message"
            )
        }
    }

    // ── Export ────────────────────────────────────────────────────────────

    fun triggerExport(): ExportResult {
        return if (isMockMode) mockTriggerExport() else realTriggerExport()
    }

    private fun mockTriggerExport(): ExportResult {
        val jobId = "mock-export-${UUID.randomUUID()}"
        val job = JobRecord(
            jobId = jobId,
            type = JobType.EXPORT,
            totalRecords = 0,
            status = "pending"
        )
        jobStore[jobId] = job
        logger.info("MOCK: Created export job {}", jobId)
        return ExportResult(jobId = jobId, status = "pending", message = "Export job queued successfully (mock mode)")
    }

    private fun realTriggerExport(): ExportResult {
        val token = getManagementToken()
        val url = "$managementApiBaseUrl/api/v2/jobs/users-exports"
        val headers = HttpHeaders().apply {
            setBearerAuth(token)
            contentType = MediaType.APPLICATION_JSON
        }
        val payload = mapOf(
            "format" to "json",
            "limit" to 500000,
            "fields" to listOf(
                mapOf("name" to "user_id"),
                mapOf("name" to "email"),
                mapOf("name" to "name"),
                mapOf("name" to "given_name"),
                mapOf("name" to "family_name"),
                mapOf("name" to "phone_number"),
                mapOf("name" to "updated_at"),
                mapOf("name" to "created_at")
            )
        )
        val response = restTemplate.postForObject(url, HttpEntity(payload, headers), Map::class.java)
            ?: throw IllegalStateException("Empty response from Auth0 export endpoint")

        val jobId = response["id"]?.toString() ?: throw IllegalStateException("No job id in export response")
        val status = response["status"]?.toString() ?: "pending"
        logger.info("REAL: Auth0 export job created: {} status={}", jobId, status)
        return ExportResult(jobId = jobId, status = status, message = "Export job submitted to Auth0")
    }

    // ── Download Link ─────────────────────────────────────────────────────

    fun getFreshDownloadLink(jobId: String): DownloadLinkResult {
        return if (isMockMode) mockGetFreshDownloadLink(jobId) else realGetFreshDownloadLink(jobId)
    }

    private fun mockGetFreshDownloadLink(jobId: String): DownloadLinkResult {
        val expiresAt = Instant.now().plusSeconds(60)
        val url = "https://mock-storage.auth0.com/exports/$jobId/users-export.json.gz?token=${UUID.randomUUID()}&expires=${expiresAt.epochSecond}"
        logger.debug("MOCK: Fresh download link for job {}: expiresAt={}", jobId, expiresAt)
        return DownloadLinkResult(jobId = jobId, downloadUrl = url, expiresAt = expiresAt)
    }

    private fun realGetFreshDownloadLink(jobId: String): DownloadLinkResult {
        val token = getManagementToken()
        val url = "$managementApiBaseUrl/api/v2/jobs/$jobId"
        val headers = HttpHeaders().apply { setBearerAuth(token) }

        val response = restTemplate.exchange(url, HttpMethod.GET, HttpEntity<Void>(headers), Map::class.java)
        val body = response.body ?: throw IllegalStateException("Empty response from Auth0 job endpoint")

        val location = body["location"]?.toString()
            ?: throw IllegalStateException("No location field in Auth0 job response for job $jobId. Status: ${body["status"]}")

        val expiresAt = Instant.now().plusSeconds(60)
        logger.info("REAL: Fresh download link retrieved for job {}", jobId)
        return DownloadLinkResult(jobId = jobId, downloadUrl = location, expiresAt = expiresAt)
    }

    // ── Download Export Stream ────────────────────────────────────────────

    fun downloadExportStream(jobId: String): InputStream {
        return if (isMockMode) mockDownloadExportStream(jobId) else realDownloadExportStream(jobId)
    }

    private fun mockDownloadExportStream(jobId: String): InputStream {
        logger.info("MOCK: Generating mock download stream for jobId={}", jobId)
        val job = jobStore[jobId]
        val totalRecords = if (job != null && job.totalRecords > 0) job.totalRecords else 100
        val mockUsers = (1..totalRecords).map { i ->
            mapOf(
                "user_id" to "auth0|mock_lods_$i",
                "email" to "mock_user_$i@example.com",
                "name" to "Mock User $i",
                "given_name" to "Mock",
                "family_name" to "User $i",
                "phone_number" to "+66899999$i",
                "created_at" to Instant.now().toString(),
                "updated_at" to Instant.now().toString()
            )
        }
        val ndjson = mockUsers.joinToString("\n") { u -> objectMapper.writeValueAsString(u) } + "\n"
        val bos = ByteArrayOutputStream()
        GZIPOutputStream(bos).use { gzos ->
            gzos.write(ndjson.toByteArray(Charsets.UTF_8))
        }
        return ByteArrayInputStream(bos.toByteArray())
    }

    private fun realDownloadExportStream(jobId: String): InputStream {
        logger.info("REAL: Downloading export stream from Auth0 for jobId={}", jobId)
        val downloadLink = realGetFreshDownloadLink(jobId)
        val url = URL(downloadLink.downloadUrl)
        val connection = url.openConnection() as java.net.HttpURLConnection
        connection.requestMethod = "GET"
        if (connection.responseCode >= 400) {
            throw IllegalStateException("Failed to download export from Auth0 S3, response code: ${connection.responseCode}")
        }
        return connection.inputStream
    }
}
