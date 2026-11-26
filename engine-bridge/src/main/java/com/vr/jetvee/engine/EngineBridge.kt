package com.vr.jetvee.engine

import uniffi.jetvee_engine.ChunkSnapshot
import uniffi.jetvee_engine.DownloadSnapshot
import uniffi.jetvee_engine.EngineSnapshot
import uniffi.jetvee_engine.HeaderEntry
import uniffi.jetvee_engine.NativeEngineBridge
import uniffi.jetvee_engine.ProbeResult
import uniffi.jetvee_engine.SavedChunkState
import java.util.concurrent.atomic.AtomicBoolean

object EngineBridge {
    private val isLoaded = AtomicBoolean(false)
    private var nativeEngine: NativeEngineBridge? = null

    init {
        ensureLoaded()
    }

    @Synchronized
    fun ensureLoaded() {
        if (!isLoaded.get()) {
            System.loadLibrary("jetvee_engine")
            isLoaded.set(true)
            nativeEngine = NativeEngineBridge(concurrencyTier = 32u, maxMemoryMb = 256u)
        }
    }

    val engine: NativeEngineBridge
        get() {
            ensureLoaded()
            return nativeEngine ?: throw IllegalStateException("Jetvee Native Engine failed to initialize")
        }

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

    fun addDownload(
        downloadId: String,
        url: String,
        rawFd: Int,
        totalSize: Long,
        headers: Map<String, String> = emptyMap()
    ) {
        val headerEntries = headers.map { (k, v) -> HeaderEntry(k, v) }
        engine.addDownloadWithFd(downloadId, url, rawFd, totalSize.coerceAtLeast(0L).toULong(), headerEntries)
    }

    fun addDownloadResumable(
        downloadId: String,
        url: String,
        rawFd: Int,
        totalSize: Long,
        savedChunks: List<SavedChunkState>,
        etag: String? = null,
        headers: Map<String, String> = emptyMap()
    ) {
        val headerEntries = headers.map { (k, v) -> HeaderEntry(k, v) }
        engine.addDownloadResumable(
            downloadId = downloadId,
            url = url,
            rawFd = rawFd,
            totalSize = totalSize.coerceAtLeast(0L).toULong(),
            headers = headerEntries,
            savedChunks = savedChunks,
            etag = etag
        )
    }

    fun startDownload(downloadId: String): Unit {
        engine.startDownload(downloadId)
    }

    fun pauseDownload(downloadId: String): Unit {
        engine.pauseDownload(downloadId)
    }

    fun removeDownload(downloadId: String): Unit {
        engine.removeDownload(downloadId)
    }

    fun setConcurrencyTier(tier: Int): Unit {
        engine.setConcurrencyTier(tier.toUInt())
    }

    fun invalidateDnsCache(): Unit {
        engine.invalidateDnsCache()
    }
}
