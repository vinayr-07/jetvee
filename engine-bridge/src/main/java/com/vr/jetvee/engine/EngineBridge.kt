package com.vr.jetvee.engine

import android.app.ActivityManager
import android.content.Context
import android.os.ParcelFileDescriptor
import uniffi.jetvee_engine.CheckpointResult
import uniffi.jetvee_engine.ChunkSnapshot
import uniffi.jetvee_engine.DownloadSnapshot
import uniffi.jetvee_engine.DurabilityPolicy
import uniffi.jetvee_engine.EngineSnapshot
import uniffi.jetvee_engine.HeaderEntry
import uniffi.jetvee_engine.NativeEngineBridge
import uniffi.jetvee_engine.ProbeResult
import uniffi.jetvee_engine.SavedChunkState
import java.io.Closeable

enum class FdOwnershipState {
    KOTLIN_OWNED,
    TRANSFERRED_TO_NATIVE,
    CLOSED_ON_PRE_TRANSFER_FAILURE,
}

class ManagedFdTransfer(
    private val closeable: Closeable,
    private val detachAction: () -> Int,
) {
    @Volatile
    var state: FdOwnershipState = FdOwnershipState.KOTLIN_OWNED
        private set

    fun <T> transferToNative(nativeInvoke: (rawFd: Int) -> T): T {
        val rawFd: Int = try {
            val fd = detachAction()
            check(fd >= 0) { "Detached file descriptor was negative: $fd" }
            state = FdOwnershipState.TRANSFERRED_TO_NATIVE
            fd
        } catch (t: Throwable) {
            if (state == FdOwnershipState.KOTLIN_OWNED) {
                runCatching { closeable.close() }
                state = FdOwnershipState.CLOSED_ON_PRE_TRANSFER_FAILURE
            }
            throw t
        }
        return nativeInvoke(rawFd)
    }

    fun closeWithoutTransfer() {
        if (state == FdOwnershipState.KOTLIN_OWNED) {
            runCatching { closeable.close() }
            state = FdOwnershipState.CLOSED_ON_PRE_TRANSFER_FAILURE
        }
    }
}

object EngineBridge {
    private val initLock = Any()

    @Volatile
    private var nativeEngine: NativeEngineBridge? = null

    @Volatile
    private var libraryLoaded: Boolean = false

    @Volatile
    private var configuredMemoryBudgetMb: Int = 0

    fun isInitialized(): Boolean = nativeEngine != null

    fun configuredMemoryBudgetMb(): Int = configuredMemoryBudgetMb

    /**
     * Thread-safe, idempotent engine initialization using actual device RAM and application
     * memory limits BEFORE constructing the native Rust engine.
     */
    fun initialize(context: Context, concurrencyTier: Int = 32): NativeEngineBridge {
        nativeEngine?.let { return it }
        synchronized(initLock) {
            nativeEngine?.let { return it }

            val appContext = context.applicationContext ?: context
            val am = appContext.getSystemService(Context.ACTIVITY_SERVICE) as? ActivityManager
            val memInfo = ActivityManager.MemoryInfo()
            am?.getMemoryInfo(memInfo)

            val totalRamMb = (memInfo.totalMem / (1024L * 1024L)).coerceAtLeast(512L)
            val availRamMb = (memInfo.availMem / (1024L * 1024L)).coerceAtLeast(64L)
            val isLowRam = am?.isLowRamDevice == true
            val runtimeMaxMb = (Runtime.getRuntime().maxMemory() / (1024L * 1024L)).coerceAtLeast(64L)

            val budgetMb = calculateNativeMemoryBudgetMb(
                totalDeviceRamMb = totalRamMb,
                availDeviceRamMb = availRamMb,
                appHeapMaxMb = runtimeMaxMb,
                isLowRamDevice = isLowRam,
                concurrencyTier = concurrencyTier,
            )

            if (!libraryLoaded) {
                System.loadLibrary("jetvee_engine")
                libraryLoaded = true
            }

            val created = NativeEngineBridge(
                concurrencyTier = concurrencyTier.coerceIn(1, 512).toUInt(),
                maxMemoryMb = budgetMb.toUInt(),
            )
            configuredMemoryBudgetMb = budgetMb
            nativeEngine = created
            return created
        }
    }

    /**
     * Computes a conservative native buffer pool budget from device RAM, available memory,
     * heap constraints, and buffer size expectations.
     */
    internal fun calculateNativeMemoryBudgetMb(
        totalDeviceRamMb: Long,
        availDeviceRamMb: Long,
        appHeapMaxMb: Long,
        isLowRamDevice: Boolean,
        concurrencyTier: Int,
    ): Int {
        val normalizedTier = concurrencyTier.coerceIn(1, 512)
        val perWorkerBufferKb = if (normalizedTier <= 128) 512 else 256
        val desiredTierMb = ((normalizedTier * perWorkerBufferKb) / 1024).coerceIn(32, 192)

        if (isLowRamDevice || totalDeviceRamMb <= 2048L) {
            val lowRamCap = (availDeviceRamMb / 4L).toInt().coerceIn(32, 64)
            return lowRamCap.coerceAtMost(desiredTierMb.coerceAtLeast(32))
        }

        val ramFractionCap = (totalDeviceRamMb / 18L).toInt().coerceIn(48, 256)
        val availFractionCap = (availDeviceRamMb / 5L).toInt().coerceIn(32, 256)
        val heapSanityCap = (appHeapMaxMb.toInt().coerceAtLeast(64) * 2).coerceIn(64, 256)

        val upperBound = minOf(ramFractionCap, availFractionCap, heapSanityCap).coerceAtLeast(32)
        return desiredTierMb.coerceIn(32, upperBound)
    }

    val engine: NativeEngineBridge
        get() = nativeEngine
            ?: throw IllegalStateException(
                "EngineBridge.initialize(context) must be called before using NativeEngineBridge"
            )

    fun getEngineVersion(): String = engine.getEngineVersion()

    fun getEngineSnapshot(): EngineSnapshot = engine.getEngineSnapshot()

    fun getDownloadSnapshot(downloadId: String): DownloadSnapshot? =
        engine.getDownloadSnapshot(downloadId)

    fun getChunksSnapshot(downloadId: String): List<ChunkSnapshot> {
        return try {
            engine.getChunksSnapshot(downloadId)
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun probeUrl(url: String, headers: Map<String, String> = emptyMap()): ProbeResult {
        val headerEntries = headers.map { (k, v) -> HeaderEntry(k, v) }
        return engine.probeUrl(url, headerEntries)
    }

    /**
     * Explicitly validates pre-transfer arguments and transfers ownership of [pfd] cleanly
     * into the native Rust engine. On any pre-transfer failure, [pfd] is closed by Kotlin.
     */
    fun addDownload(
        downloadId: String,
        url: String,
        pfd: ParcelFileDescriptor,
        totalSize: Long,
        headers: Map<String, String> = emptyMap(),
    ): FdOwnershipState {
        val transfer = ManagedFdTransfer(pfd) { pfd.detachFd() }
        val engineRef: NativeEngineBridge
        val headerEntries: List<HeaderEntry>
        val normalizedSize: ULong
        try {
            engineRef = engine
            headerEntries = headers.map { (k, v) -> HeaderEntry(k, v) }
            normalizedSize = totalSize.coerceAtLeast(0L).toULong()
        } catch (t: Throwable) {
            transfer.closeWithoutTransfer()
            throw t
        }
        transfer.transferToNative { rawFd ->
            engineRef.addDownloadWithFd(downloadId, url, rawFd, normalizedSize, headerEntries)
        }
        return transfer.state
    }

    fun addDownloadResumable(
        downloadId: String,
        url: String,
        pfd: ParcelFileDescriptor,
        totalSize: Long,
        savedChunks: List<SavedChunkState>,
        etag: String? = null,
        headers: Map<String, String> = emptyMap(),
    ): FdOwnershipState {
        val transfer = ManagedFdTransfer(pfd) { pfd.detachFd() }
        val engineRef: NativeEngineBridge
        val headerEntries: List<HeaderEntry>
        val normalizedSize: ULong
        try {
            engineRef = engine
            headerEntries = headers.map { (k, v) -> HeaderEntry(k, v) }
            normalizedSize = totalSize.coerceAtLeast(0L).toULong()
        } catch (t: Throwable) {
            transfer.closeWithoutTransfer()
            throw t
        }
        transfer.transferToNative { rawFd ->
            engineRef.addDownloadResumable(
                downloadId = downloadId,
                url = url,
                rawFd = rawFd,
                totalSize = normalizedSize,
                headers = headerEntries,
                savedChunks = savedChunks,
                etag = etag,
            )
        }
        return transfer.state
    }

    fun startDownload(downloadId: String) {
        engine.startDownload(downloadId)
    }

    fun pauseDownload(downloadId: String) {
        engine.pauseDownload(downloadId)
    }

    fun checkpointDownload(
        downloadId: String,
        policy: DurabilityPolicy = DurabilityPolicy.SYNC_DATA,
    ): CheckpointResult = engine.checkpointDownload(downloadId, policy)

    fun removeDownload(
        downloadId: String,
        policy: DurabilityPolicy = DurabilityPolicy.SYNC_DATA,
    ) {
        engine.removeDownloadWithPolicy(downloadId, policy)
    }

    fun setConcurrencyTier(tier: Int) {
        engine.setConcurrencyTier(tier.coerceIn(1, 512).toUInt())
    }

    fun setResourceLimits(
        globalCapacity: Int,
        perDownloadCapacity: Int,
        perHostCapacity: Int,
        maxHedgesPerDownload: Int = 2,
    ) {
        engine.setResourceLimits(
            globalCapacity = globalCapacity.coerceIn(1, 512).toUInt(),
            perDownloadCapacity = perDownloadCapacity.coerceIn(1, 512).toUInt(),
            perHostCapacity = perHostCapacity.coerceIn(1, 512).toUInt(),
            maxHedgesPerDownload = maxHedgesPerDownload.coerceIn(1, 16).toUInt(),
        )
    }

    fun invalidateDnsCache() {
        engine.invalidateDnsCache()
    }
}
