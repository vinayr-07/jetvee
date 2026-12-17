package com.vr.jetvee.ui

import com.vr.jetvee.service.ConnectivityStatus
import com.vr.jetvee.service.NetworkState
import com.vr.jetvee.service.UrlMetadata
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.yield
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class HardeningUiRegressionTest {

    @Test
    fun olderProbeCompletingAfterNewerProbeNeverOverwritesState() = runBlocking {
        val gateOld = CompletableDeferred<UrlMetadata>()
        val gateNew = CompletableDeferred<UrlMetadata>()

        val coordinator = ProbeCoordinator(this) { url ->
            when {
                url.contains("old.example") -> gateOld.await()
                url.contains("new.example") -> gateNew.await()
                else -> UrlMetadata(url = url, fileName = "fallback.bin", isSuccess = true)
            }
        }

        // Start probe 1 (slow)
        val urlOld = "https://old.example/slow.iso"
        coordinator.onUrlEdited(urlOld)
        coordinator.startProbe(urlOld)
        yield()
        assertTrue(coordinator.state.value.isProbing)

        // User edits URL to URL 2 and starts probe 2 (fast) before probe 1 finishes
        val urlNew = "https://new.example/fast.zip"
        coordinator.onUrlEdited(urlNew)
        coordinator.startProbe(urlNew)
        yield()

        // Newer probe finishes FIRST
        gateNew.complete(
            UrlMetadata(
                url = urlNew,
                contentLength = 2048L,
                fileName = "fast.zip",
                mimeType = "application/zip",
                acceptsRanges = true,
                isSuccess = true,
            )
        )
        yield()

        assertFalse(coordinator.state.value.isProbing)
        assertEquals(urlNew, coordinator.state.value.probedForUrl)
        assertEquals("fast.zip", coordinator.state.value.metadata?.fileName)
        assertEquals(2048L, coordinator.state.value.metadata?.contentLength)

        // Stale older probe completes AFTER newer probe — MUST be ignored completely
        gateOld.complete(
            UrlMetadata(
                url = urlOld,
                contentLength = 999_999_999L,
                fileName = "slow.iso",
                mimeType = "application/octet-stream",
                acceptsRanges = false,
                isSuccess = true,
            )
        )
        yield()

        assertEquals(urlNew, coordinator.state.value.currentUrl)
        assertEquals(urlNew, coordinator.state.value.probedForUrl)
        assertEquals("fast.zip", coordinator.state.value.metadata?.fileName)
        assertEquals(2048L, coordinator.state.value.metadata?.contentLength)

        coordinator.dispose()
    }

    @Test
    fun connectivityBannerReflectsActualConnectivityStateAccurately() {
        assertNull(
            connectivityBannerMessage(
                NetworkState(
                    status = ConnectivityStatus.ONLINE_VALIDATED,
                    hasNetwork = true,
                    hasInternetCapability = true,
                    isValidated = true,
                )
            )
        )
        assertNotNull(
            connectivityBannerMessage(
                NetworkState(
                    status = ConnectivityStatus.CONNECTED_UNVALIDATED,
                    hasNetwork = true,
                    hasInternetCapability = true,
                    isValidated = false,
                )
            )
        )
        val portalMsg = connectivityBannerMessage(
            NetworkState(
                status = ConnectivityStatus.CAPTIVE_PORTAL,
                hasNetwork = true,
                hasInternetCapability = true,
                isCaptivePortal = true,
            )
        )
        assertTrue(portalMsg!!.contains("Captive portal", ignoreCase = true))

        val offlineMsg = connectivityBannerMessage(NetworkState.offline())
        assertTrue(offlineMsg!!.contains("Offline", ignoreCase = true))
    }
}
