package com.example.auth0sync

import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.event.EventListener
import org.springframework.boot.context.event.ApplicationReadyEvent

@SpringBootApplication
class Auth0SyncApplication(
    @Value("\${mock.auth0}") private val isMockMode: Boolean,
    @Value("\${spring.application.name}") private val appName: String
) {
    @EventListener(ApplicationReadyEvent::class)
    fun onStartup() {
        val mode = if (isMockMode) "MOCK (offline simulation)" else "REAL (Auth0 SaaS)"
        val banner = """
            ╔══════════════════════════════════════════════════════════╗
            ║         AUTH0 SYNC - HOP 3 MIDDLE API LAYER             ║
            ║                                                          ║
            ║  App   : $appName
            ║  Mode  : $mode
            ║  Port  : 8080                                            ║
            ║  Docs  : http://localhost:8080/api/v1                    ║
            ╚══════════════════════════════════════════════════════════╝
        """.trimIndent()
        println(banner)
    }
}

fun main(args: Array<String>) {
    runApplication<Auth0SyncApplication>(*args)
}
