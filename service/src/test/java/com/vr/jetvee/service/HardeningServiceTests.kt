package com.vr.jetvee.service

import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.util.concurrent.atomic.AtomicInteger

private class FakeMediaStoreOps(
    var available: Boolean = true,
    var insertUri: String? = "content://media/external_primary/downloads/42",
    var insertThrows: Throwable? = null,
    var rowsUpdated: Int = 1,
    var queriedState: MediaStoreEntryState? = null,
) : MediaStoreOps {
    var deletedUris = mutableListOf<String>()

    override fun isAvailable(): Boolean = available

    override fun insertPending(fileName: String, mimeType: String): String? {
        insertThrows?.let { throw it }
        return insertUri
    }

    override fun writeFromStaged(uriString: String, stagedFile: File): Long = stagedFile.length()

    override fun updatePendingCleared(uriString: String): Int = rowsUpdated

    override fun queryPendingAndSize(uriString: String): MediaStoreEntryState? = queriedState

    override fun deleteEntry(uriString: String): Int {
        deletedUris.add(uriString)
        return 1
    }
}

class HardeningServiceTests {

    @Rule
    @JvmField
    val tempFolder = TemporaryFolder()

    @Test
    fun filenameSanitizerBlocksTraversalControlBidiDotsLengthAndDosReservedNames() {
        assertEquals("passwd", FilenameSanitizer.sanitizeFilename("../../../../etc/passwd"))
        assertEquals("payload.bin", FilenameSanitizer.sanitizeFilename("C:\\Users\\evil\\..\\payload.bin"))
        assertEquals("download", FilenameSanitizer.sanitizeFilename(".."))
        assertEquals("download", FilenameSanitizer.sanitizeFilename("../../.."))
        assertEquals("env", FilenameSanitizer.sanitizeFilename(".env"))
        assertEquals("secret.zip", FilenameSanitizer.sanitizeFilename("%2e%2e%2f%5csecret.zip"))

        val bidiAttack = "invoice\u202Egpj.exe\u0000\n"
        val sanitizedBidi = FilenameSanitizer.sanitizeFilename(bidiAttack)
        assertFalse(sanitizedBidi.contains('\u202E'))
        assertFalse(sanitizedBidi.contains('\u0000'))
        assertEquals("invoicegpj.exe", sanitizedBidi)

        assertEquals("_CON.txt", FilenameSanitizer.sanitizeFilename("CON.txt"))
        assertEquals("_nul", FilenameSanitizer.sanitizeFilename("nul"))

        val hugeUtf8 = "é".repeat(200) + ".tar.gz"
        val clamped = FilenameSanitizer.sanitizeFilename(hugeUtf8)
        assertTrue(clamped.endsWith(".gz"))
        assertTrue(clamped.toByteArray(Charsets.UTF_8).size <= 180)
    }

    @Test
    fun resolveSafeDestinationPreventsOverwritesAndConfinesCanonicalPath() {
        val dir = tempFolder.newFolder("downloads")
        val f1 = FilenameSanitizer.resolveSafeDestinationFile(dir, "video.mp4", CollisionPolicy.UNIQUE_SUFFIX)
        f1.writeText("first")
        val f2 = FilenameSanitizer.resolveSafeDestinationFile(dir, "video.mp4", CollisionPolicy.UNIQUE_SUFFIX)
        f2.writeText("second")
        assertEquals("video.mp4", f1.name)
        assertEquals("video (1).mp4", f2.name)
        assertEquals("first", f1.readText())
        assertEquals("second", f2.readText())

        var failConflict = false
        try {
            FilenameSanitizer.resolveSafeDestinationFile(dir, "video.mp4", CollisionPolicy.FAIL_IF_EXISTS)
        } catch (_: IllegalStateException) {
            failConflict = true
        }
        assertTrue(failConflict)

        var escapeBlocked = false
        try {
            FilenameSanitizer.assertConfinedInDirectory(dir, File(tempFolder.root, "outside.bin"))
        } catch (_: SecurityException) {
            escapeBlocked = true
        }
        assertTrue(escapeBlocked)
    }

    @Test
    fun finalizationVerifiesMediaStoreAndPreservesStagingOnEveryFailureMode() {
        val stagingDir = tempFolder.newFolder("staging")
        val outDir = tempFolder.newFolder("out")
        val payload = ByteArray(4096) { 0x5A }

        // 1. Update 0 rows -> Failure & staging preserved
        val staged1 = File(stagingDir, "dl1.part").apply { writeBytes(payload) }
        val opsUpdateZero = FakeMediaStoreOps(
            rowsUpdated = 0,
            queriedState = MediaStoreEntryState(isPending = 0, verifiedSizeBytes = 4096),
        )
        val fm1 = FileManager(null, opsUpdateZero, stagingDir, outDir)
        val out1 = fm1.finalizeStagingToMediaStore(staged1.absolutePath, "a.bin", expectedTotalBytes = 4096L)
        assertTrue(out1 is FinalizationOutcome.Failure)
        assertTrue((out1 as FinalizationOutcome.Failure).recoverableStagingPreserved)
        assertTrue(staged1.exists())
        assertTrue(opsUpdateZero.deletedUris.isNotEmpty())

        // 2. Entry still pending after update -> Failure & staging preserved
        val opsStillPending = FakeMediaStoreOps(
            rowsUpdated = 1,
            queriedState = MediaStoreEntryState(isPending = 1, verifiedSizeBytes = 4096),
        )
        val fm2 = FileManager(null, opsStillPending, stagingDir, outDir)
        val out2 = fm2.finalizeStagingToMediaStore(staged1.absolutePath, "a.bin", expectedTotalBytes = 4096L)
        assertTrue(out2 is FinalizationOutcome.Failure)
        assertTrue(staged1.exists())

        // 3. Missing entry after update -> Failure & staging preserved
        val opsMissing = FakeMediaStoreOps(rowsUpdated = 1, queriedState = null)
        val fm3 = FileManager(null, opsMissing, stagingDir, outDir)
        val out3 = fm3.finalizeStagingToMediaStore(staged1.absolutePath, "a.bin", expectedTotalBytes = 4096L)
        assertTrue(out3 is FinalizationOutcome.Failure)
        assertTrue(staged1.exists())

        // 4. Size mismatch before finalization -> Failure & staging preserved
        val fm4 = FileManager(null, FakeMediaStoreOps(), stagingDir, outDir)
        val out4 = fm4.finalizeStagingToMediaStore(staged1.absolutePath, "a.bin", expectedTotalBytes = 8192L)
        assertTrue(out4 is FinalizationOutcome.Failure)
        assertTrue(staged1.exists())

        // 5. Verified MediaStore success -> deletes staging cleanly
        val opsOk = FakeMediaStoreOps(
            rowsUpdated = 1,
            queriedState = MediaStoreEntryState(isPending = 0, verifiedSizeBytes = 4096L),
        )
        val fm5 = FileManager(null, opsOk, stagingDir, outDir)
        val out5 = fm5.finalizeStagingToMediaStore(staged1.absolutePath, "a.bin", expectedTotalBytes = 4096L)
        assertTrue(out5 is FinalizationOutcome.Success)
        assertEquals(4096L, (out5 as FinalizationOutcome.Success).verifiedSizeBytes)
        assertFalse(staged1.exists())

        // 6. Direct directory fallback truncates stale trailing bytes on explicit OVERWRITE and succeeds
        val stagedFallback = File(stagingDir, "dl2.part").apply { writeBytes(payload) }
        val existingTarget = File(outDir, "overwrite.bin").apply { writeBytes(ByteArray(16384) { 0x11 }) }
        val fmFallback = FileManager(null, FakeMediaStoreOps(available = false), stagingDir, outDir)
        val outFallback = fmFallback.finalizeStagingToMediaStore(
            stagingPath = stagedFallback.absolutePath,
            fileName = "overwrite.bin",
            expectedTotalBytes = 4096L,
            collisionPolicy = CollisionPolicy.OVERWRITE,
        )
        assertTrue(outFallback is FinalizationOutcome.Success)
        assertEquals(4096L, existingTarget.length())
        assertFalse(stagedFallback.exists())
    }

    @Test
    fun perDownloadOperationCoordinatorSerializesSafelyWithoutLockMapRace() = runBlocking {
        val coordinator = PerDownloadOperationCoordinator()
        val activeInside = AtomicInteger(0)
        val maxConcurrent = AtomicInteger(0)
        val completedCount = AtomicInteger(0)

        val jobs = (1..24).map { idx ->
            async {
                coordinator.withLock("same-dl") {
                    val cur = activeInside.incrementAndGet()
                    maxConcurrent.updateAndGet { maxOf(it, cur) }
                    if (idx % 3 == 0) delay(5)
                    completedCount.incrementAndGet()
                    activeInside.decrementAndGet()
                }
            }
        }
        jobs.awaitAll()

        assertEquals(1, maxConcurrent.get())
        assertEquals(24, completedCount.get())
        assertEquals(0, coordinator.activeLockEntryCount())
    }

    @Test
    fun networkStateDistinguishesAllCapabilitiesAndIgnoresNonDefaultNetworkLoss() {
        val online = NetworkState.evaluateCapabilities(
            hasNetwork = true,
            hasInternetCapability = true,
            isValidated = true,
            isCaptivePortal = false,
            isRestricted = false,
        )
        assertEquals(ConnectivityStatus.ONLINE_VALIDATED, online.status)

        val unvalidated = NetworkState.evaluateCapabilities(
            hasNetwork = true,
            hasInternetCapability = true,
            isValidated = false,
            isCaptivePortal = false,
            isRestricted = false,
        )
        assertEquals(ConnectivityStatus.CONNECTED_UNVALIDATED, unvalidated.status)

        val portal = NetworkState.evaluateCapabilities(
            hasNetwork = true,
            hasInternetCapability = true,
            isValidated = false,
            isCaptivePortal = true,
            isRestricted = false,
        )
        assertEquals(ConnectivityStatus.CAPTIVE_PORTAL, portal.status)
        assertFalse(portal.isNetworkAvailable)

        val restricted = NetworkState.evaluateCapabilities(
            hasNetwork = true,
            hasInternetCapability = true,
            isValidated = true,
            isCaptivePortal = false,
            isRestricted = true,
        )
        assertEquals(ConnectivityStatus.RESTRICTED, restricted.status)
        assertFalse(restricted.isNetworkAvailable)

        // Losing Wi-Fi ("net-wifi") when cellular ("net-cell") is active default keeps device ONLINE
        val afterSecondaryLost = ConnectivityObserver.resolveOnNetworkLost(
            lostNetworkKey = "net-wifi",
            trackedDefaultKey = "net-cell",
            currentActiveNetworkKey = "net-cell",
            currentActiveNetworkState = online,
        )
        assertEquals(ConnectivityStatus.ONLINE_VALIDATED, afterSecondaryLost.status)

        // Losing active default ("net-cell") with no replacement transitions to OFFLINE
        val afterDefaultLost = ConnectivityObserver.resolveOnNetworkLost(
            lostNetworkKey = "net-cell",
            trackedDefaultKey = "net-cell",
            currentActiveNetworkKey = null,
            currentActiveNetworkState = null,
        )
        assertEquals(ConnectivityStatus.OFFLINE, afterDefaultLost.status)
    }
}
