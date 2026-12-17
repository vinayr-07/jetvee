package com.vr.jetvee.service

import com.vr.jetvee.engine.EngineBridge
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

data class UrlMetadata(
    val url: String,
    val contentLength: Long = -1L,
    val fileName: String = "download",
    val mimeType: String = "application/octet-stream",
    val acceptsRanges: Boolean = false,
    val etag: String? = null,
    val lastModified: String? = null,
    val isSuccess: Boolean = false,
    val errorMessage: String? = null
)

object UrlProbe {

    /**
     * Probes URL metadata directly through the native Rust Hyper/Rustls engine so DNS resolution,
     * redirect chasing, and TLS 1.3 PSK session tickets are warmed before workers launch.
     */
    suspend fun probe(rawUrl: String): UrlMetadata = withContext(Dispatchers.IO) {
        val trimmed = rawUrl.trim()
        if (!trimmed.startsWith("http://", ignoreCase = true) && !trimmed.startsWith("https://", ignoreCase = true)) {
            return@withContext UrlMetadata(
                url = trimmed,
                errorMessage = "Invalid URL scheme. Must begin with http:// or https://"
            )
        }

        try {
            val nativeRes = EngineBridge.probeUrl(trimmed)
            if (nativeRes.errorMessage != null) {
                return@withContext UrlMetadata(
                    url = nativeRes.resolvedUrl,
                    fileName = FilenameSanitizer.sanitizeFilename(nativeRes.fileName),
                    errorMessage = nativeRes.errorMessage
                )
            }
            UrlMetadata(
                url = nativeRes.resolvedUrl,
                contentLength = nativeRes.contentLength,
                fileName = FilenameSanitizer.sanitizeFilename(nativeRes.fileName),
                mimeType = nativeRes.mimeType,
                acceptsRanges = nativeRes.acceptsRanges,
                etag = nativeRes.etag,
                lastModified = nativeRes.lastModified,
                isSuccess = true
            )
        } catch (e: Throwable) {
            UrlMetadata(
                url = trimmed,
                errorMessage = e.message ?: "Failed to probe host"
            )
        }
    }
}
