package com.vr.jetvee.ui

import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.ZoneOffset

class DashboardUiStateTest {
    @Test
    fun defaultUiStateHasExpectedEngineDefaults() {
        val state = DashboardUiState()
        assertEquals(32, state.configuredConcurrencyTier)
        assertTrue(state.useFuseBypassStaging)
        assertEquals(0, state.activeDownloadsCount)
        assertEquals(0L, state.aggregateSpeedBps)
        assertTrue(state.downloads.isEmpty())
    }

    @Test
    fun downloadJobProgressRatioHandlesZeroAndKnownSizes() {
        val unknownSizeJob = DownloadJob(
            id = "j1",
            originalUrl = "https://example.test/stream",
            resolvedUrl = "https://example.test/stream",
            fileName = "stream.bin",
            totalBytes = 0L,
            downloadedBytes = 1024L,
            status = DownloadStatus.DOWNLOADING
        )
        val unknownProgress = if (unknownSizeJob.totalBytes > 0) {
            unknownSizeJob.downloadedBytes.toFloat() / unknownSizeJob.totalBytes.toFloat()
        } else 0f
        assertEquals(0f, unknownProgress, 0.0001f)

        val knownSizeJob = unknownSizeJob.copy(totalBytes = 2048L)
        val knownProgress = knownSizeJob.downloadedBytes.toFloat() / knownSizeJob.totalBytes.toFloat()
        assertEquals(0.5f, knownProgress, 0.0001f)
    }

    @Test
    fun downloadTimeAndDurationFormattersWorkAccurately() {
        assertEquals("--", formatDownloadTimestamp(0L, ZoneOffset.UTC))
        assertEquals("00:01:05", formatDownloadTimestamp(65_000L, ZoneOffset.UTC))
        assertEquals("450ms", formatDownloadDuration(450L))
        assertEquals("12.4s", formatDownloadDuration(12_400L))
        assertEquals("2m 5s", formatDownloadDuration(125_000L))
        assertEquals("1h 2m 3s", formatDownloadDuration(3_723_000L))
    }
}
