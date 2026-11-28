package com.vr.jetvee.ui

import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.Locale

private val TIME_FORMATTER: DateTimeFormatter =
    DateTimeFormatter.ofPattern("HH:mm:ss", Locale.getDefault())

fun formatDownloadTimestamp(
    epochMs: Long,
    zoneId: ZoneId = ZoneId.systemDefault()
): String {
    if (epochMs <= 0L) return "--"
    return Instant.ofEpochMilli(epochMs).atZone(zoneId).format(TIME_FORMATTER)
}

fun formatDownloadDuration(durationMs: Long): String {
    val safeMs = durationMs.coerceAtLeast(0L)
    if (safeMs < 1000L) {
        return "${safeMs}ms"
    }
    val totalSeconds = safeMs / 1000L
    if (totalSeconds < 60L) {
        val tenths = (safeMs % 1000L) / 100L
        return if (tenths > 0L) "${totalSeconds}.${tenths}s" else "${totalSeconds}s"
    }
    val hours = totalSeconds / 3600L
    val minutes = (totalSeconds % 3600L) / 60L
    val seconds = totalSeconds % 60L
    return when {
        hours > 0L -> "${hours}h ${minutes}m ${seconds}s"
        else -> "${minutes}m ${seconds}s"
    }
}
