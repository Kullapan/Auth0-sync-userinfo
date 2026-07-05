package com.example.auth0sync.service

import com.example.auth0sync.controller.EmailSummaryRequest
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardOpenOption
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

@Service
class EmailGatewayService(
    @Value("\${email.log.path}") val logPath: String
) {
    private val logger = LoggerFactory.getLogger(EmailGatewayService::class.java)
    private val timestampFmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

    fun sendSummary(request: EmailSummaryRequest): String {
        val timestamp = LocalDateTime.now().format(timestampFmt)
        val html = buildHtmlSummary(request, timestamp)

        logger.info("========== EMAIL NOTIFICATION SUMMARY ==========")
        logger.info(html)
        logger.info("=================================================")

        val path = Paths.get(logPath).toAbsolutePath()
        val separator = "\n<!-- ==================== $timestamp ==================== -->\n"
        Files.write(
            path,
            (separator + html + "\n").toByteArray(Charsets.UTF_8),
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND
        )

        logger.info("Email summary written to: $path")
        return path.toString()
    }

    private fun buildHtmlSummary(request: EmailSummaryRequest, timestamp: String): String {
        val errorTableHtml = if (request.totalErrors > 0 && request.errorDetails.isNotEmpty()) {
            val rows = request.errorDetails.joinToString("\n") { err ->
                """
                        <tr>
                            <td style="padding:6px 10px; border:1px solid #ddd;">${escapeHtml(err.userId)}</td>
                            <td style="padding:6px 10px; border:1px solid #ddd;">${escapeHtml(err.email)}</td>
                            <td style="padding:6px 10px; border:1px solid #ddd; color:#c0392b;">${escapeHtml(err.errorCode)}</td>
                            <td style="padding:6px 10px; border:1px solid #ddd;">${escapeHtml(err.message)}</td>
                        </tr>
                """.trimIndent()
            }
            """
            <h3 style="color:#c0392b; margin-top:30px;">Error Detail</h3>
            <table style="border-collapse:collapse; width:100%; font-family:Arial,sans-serif; font-size:13px;">
                <thead>
                    <tr style="background:#c0392b; color:#fff;">
                        <th style="padding:8px 10px; border:1px solid #ddd; text-align:left;">User ID</th>
                        <th style="padding:8px 10px; border:1px solid #ddd; text-align:left;">Email</th>
                        <th style="padding:8px 10px; border:1px solid #ddd; text-align:left;">Error Code</th>
                        <th style="padding:8px 10px; border:1px solid #ddd; text-align:left;">Message</th>
                    </tr>
                </thead>
                <tbody>
                    $rows
                </tbody>
            </table>
            """.trimIndent()
        } else {
            "<p style=\"color:#27ae60;\">✅ No errors recorded for this sync run.</p>"
        }

        val statusColor = if (request.totalErrors == 0) "#27ae60" else "#e67e22"
        val statusLabel = if (request.totalErrors == 0) "SUCCESS" else "COMPLETED WITH ERRORS"

        return """
<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"><title>Auth0 Sync Summary</title></head>
<body style="font-family:Arial,sans-serif; background:#f4f6f9; padding:20px;">
    <div style="max-width:800px; margin:0 auto; background:#fff; border-radius:8px; overflow:hidden; box-shadow:0 2px 8px rgba(0,0,0,0.1);">
        <div style="background:#2c3e50; color:#fff; padding:20px 30px;">
            <h1 style="margin:0; font-size:22px;">🔄 Auth0 Sync — Daily Incremental Report</h1>
            <p style="margin:5px 0 0; font-size:13px; color:#bdc3c7;">Generated: $timestamp</p>
        </div>
        <div style="padding:25px 30px;">
            <p style="margin:0 0 15px;">
                <strong>Status: </strong>
                <span style="color:$statusColor; font-weight:bold;">$statusLabel</span>
            </p>
            <h3 style="color:#2c3e50; border-bottom:2px solid #ecf0f1; padding-bottom:8px;">Sync Summary</h3>
            <table style="border-collapse:collapse; width:100%; font-family:Arial,sans-serif; font-size:14px;">
                <tbody>
                    <tr style="background:#f9f9f9;">
                        <td style="padding:10px 14px; border:1px solid #ddd; font-weight:bold; width:40%;">Total Synced</td>
                        <td style="padding:10px 14px; border:1px solid #ddd; color:#27ae60; font-weight:bold;">${request.totalSynced}</td>
                    </tr>
                    <tr>
                        <td style="padding:10px 14px; border:1px solid #ddd; font-weight:bold;">Total Errors</td>
                        <td style="padding:10px 14px; border:1px solid #ddd; color:${if (request.totalErrors > 0) "#c0392b" else "#27ae60"}; font-weight:bold;">${request.totalErrors}</td>
                    </tr>
                    <tr style="background:#f9f9f9;">
                        <td style="padding:10px 14px; border:1px solid #ddd; font-weight:bold;">Duration</td>
                        <td style="padding:10px 14px; border:1px solid #ddd;">${request.durationSeconds}s</td>
                    </tr>
                    <tr>
                        <td style="padding:10px 14px; border:1px solid #ddd; font-weight:bold;">Chunks Processed</td>
                        <td style="padding:10px 14px; border:1px solid #ddd;">${request.chunksProcessed}</td>
                    </tr>
                </tbody>
            </table>
            $errorTableHtml
        </div>
        <div style="background:#ecf0f1; padding:12px 30px; font-size:12px; color:#7f8c8d; text-align:center;">
            Auth0 Sync API — Hop 3 Middle API Layer &nbsp;|&nbsp; $timestamp
        </div>
    </div>
</body>
</html>
        """.trimIndent()
    }

    private fun escapeHtml(text: String): String =
        text.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("\"", "&quot;")
            .replace("'", "&#39;")
}
