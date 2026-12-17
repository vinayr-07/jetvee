package com.vr.jetvee.service

import android.content.Context
import android.net.Uri
import android.os.ParcelFileDescriptor
import android.os.StatFs
import com.vr.jetvee.data.local.SettingsStore
import com.vr.jetvee.data.model.Chunk
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import com.vr.jetvee.data.repository.DownloadRepository
import com.vr.jetvee.engine.EngineBridge
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import uniffi.jetvee_engine.DownloadSnapshot
import uniffi.jetvee_engine.SavedChunkState
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

data class EngineRuntimeState(
    val aggregateSpeedBps: Long = 0L,
    val activeWorkerCount: Int = 0,
    val optimalWorkerCount: Int = 8,
    val configuredConcurrencyTier: Int = 32,
    val bufferPoolUsedMb: Double = 0.0,
    val bufferPoolCapacityMb: Double = 384.0,
    val activeDownloadsCount: Int = 0,
    val protocolMode: String = "HTTP/1.1 Keep-Alive",
    val hedgesTriggered: Int = 0,
    val slowReplacements: Int = 0,
    val isNetworkAvailable: Boolean = true,
    val useFuseBypassStaging: Boolean = true,
    val engineVersion: String = "Initializing..."
)

/**
 * Application-scoped download coordinator that survives Activity recreation/destruction so
 * wake locks, snapshot polling, chunk checkpoints, and MediaStore finalization complete reliably
 * even when downloads finish in the background under UIDT JobService.
 */
class AppDownloadCoordinator private constructor(context: Context) {
    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    val repository = DownloadRepository(appContext, loadImmediately = false)
    private val fileManager = FileManager(appContext)
    private val settingsStore = SettingsStore(appContext)
    private val powerManager = DownloadPowerManager(appContext)
    private val connectivityObserver = ConnectivityObserver(appContext) {
        try {
            EngineBridge.invalidateDnsCache()
        } catch (_: Throwable) {}
    }

    private val _engineState = MutableStateFlow(EngineRuntimeState())
    val engineState: StateFlow<EngineRuntimeState> = _engineState.asStateFlow()
    val downloads: StateFlow<List<DownloadJob>> = repository.downloads

    private val finalizingIds = ConcurrentHashMap.newKeySet<String>()
    private var pollTickCounter = 0

    companion object {
        @Volatile
        private var instance: AppDownloadCoordinator? = null

        fun getInstance(context: Context): AppDownloadCoordinator {
            return instance ?: synchronized(this) {
                instance ?: AppDownloadCoordinator(context).also { instance = it }
            }
        }
    }

    init {
        try {
            val version = EngineBridge.getEngineVersion()
            _engineState.value = _engineState.value.copy(engineVersion = version)
        } catch (e: Throwable) {
            _engineState.value = _engineState.value.copy(engineVersion = "Native engine offline: ${e.message}")
        }

        // Load SQLite download history and DataStore preferences off the main thread
        scope.launch {
            repository.loadPersistedDownloads()
            val tier = settingsStore.concurrencyTierFlow.first()
            val bypass = settingsStore.fuseBypassEnabledFlow.first()
            try {
                EngineBridge.setConcurrencyTier(tier)
            } catch (_: Throwable) {}
            _engineState.value = _engineState.value.copy(
                configuredConcurrencyTier = tier,
                useFuseBypassStaging = bypass
            )
        }

        try {
            connectivityObserver.start()
        } catch (_: Throwable) {}

        scope.launch {
            connectivityObserver.isNetworkAvailable.collect { online ->
                _engineState.value = _engineState.value.copy(isNetworkAvailable = online)
            }
        }

        DownloadServiceCoordinator.onSystemInterruptPause = {
            pauseAllActiveDownloadsAsync()
        }

        scope.launch {
            repository.downloads.collect { list ->
                val active = list.count { it.status == DownloadStatus.DOWNLOADING }
                val busy = list.count {
                    it.status == DownloadStatus.DOWNLOADING || it.status == DownloadStatus.FINALIZING
                }
                val aggSpeed = list.filter { it.status == DownloadStatus.DOWNLOADING }.sumOf { it.speedBps }
                val workers = list.filter { it.status == DownloadStatus.DOWNLOADING }.sumOf { it.activeWorkers }

                powerManager.setDownloadsActive(busy > 0)
                if (busy == 0) {
                    DownloadServiceCoordinator.cancelUidtJob(appContext)
                }

                _engineState.value = _engineState.value.copy(
                    activeDownloadsCount = active,
                    aggregateSpeedBps = aggSpeed,
                    activeWorkerCount = workers
                )
            }
        }

        // Live 500ms native engine snapshot synchronizer
        scope.launch {
            while (isActive) {
                delay(500)
                pollTickCounter++
                try {
                    val snapshot = EngineBridge.getEngineSnapshot()
                    _engineState.value = _engineState.value.copy(
                        configuredConcurrencyTier = snapshot.concurrencyTier.toInt(),
                        activeWorkerCount = snapshot.activeWorkers.toInt(),
                        optimalWorkerCount = snapshot.optimalWorkers.toInt(),
                        bufferPoolUsedMb = snapshot.bufferPoolUsedBytes.toDouble() / (1024.0 * 1024.0),
                        bufferPoolCapacityMb = snapshot.bufferPoolCapacityBytes.toDouble() / (1024.0 * 1024.0),
                        protocolMode = snapshot.protocolMode,
                        hedgesTriggered = snapshot.hedgesTriggered.toInt(),
                        slowReplacements = snapshot.slowReplacements.toInt(),
                        aggregateSpeedBps = snapshot.aggregateSpeedBps.toLong()
                    )

                    val persistProgressNow = pollTickCounter % 4 == 0
                    for (dl in repository.downloads.value) {
                        if (dl.status == DownloadStatus.DOWNLOADING) {
                            val dlSnapshot = EngineBridge.getDownloadSnapshot(dl.id) ?: continue

                            when {
                                dlSnapshot.status == "Failed" -> {
                                    val checkpointReady = runCatching {
                                        EngineBridge.pauseDownload(dl.id)
                                    }.isSuccess
                                    if (checkpointReady) saveChunkCheckpoint(dl.id)
                                    val finalSnap = runCatching {
                                        EngineBridge.getDownloadSnapshot(dl.id)
                                    }.getOrNull() ?: dlSnapshot
                                    repository.updateProgress(
                                        id = dl.id,
                                        downloadedBytes = finalSnap.downloadedBytes.toLong(),
                                        totalBytes = finalSnap.totalBytes.toLong(),
                                        speedBps = 0L,
                                        etaSeconds = 0L,
                                        activeWorkers = 0,
                                        optimalWorkers = finalSnap.optimalWorkers.toInt(),
                                        protocol = finalSnap.protocol,
                                        resolvedUrl = finalSnap.resolvedUrl,
                                        etag = finalSnap.etag,
                                        errorMessage = finalSnap.errorMessage ?: "Download failed",
                                        status = DownloadStatus.FAILED,
                                        persistToDb = true
                                    )
                                }

                                dlSnapshot.status == "Completed" -> {
                                    saveChunkCheckpoint(dl.id)
                                    finalizeCompletedDownload(dl, dlSnapshot)
                                }

                                else -> {
                                    repository.updateProgress(
                                        id = dl.id,
                                        downloadedBytes = dlSnapshot.downloadedBytes.toLong(),
                                        totalBytes = dlSnapshot.totalBytes.toLong(),
                                        speedBps = dlSnapshot.speedBps.toLong(),
                                        etaSeconds = dlSnapshot.etaSeconds.toLong(),
                                        activeWorkers = dlSnapshot.activeWorkers.toInt(),
                                        optimalWorkers = dlSnapshot.optimalWorkers.toInt(),
                                        protocol = dlSnapshot.protocol,
                                        resolvedUrl = dlSnapshot.resolvedUrl,
                                        etag = dlSnapshot.etag,
                                        status = DownloadStatus.DOWNLOADING,
                                        persistToDb = persistProgressNow
                                    )
                                }
                            }
                        }
                    }
                } catch (_: Throwable) {}
            }
        }
    }

    private fun finalizeCompletedDownload(dl: DownloadJob, dlSnapshot: DownloadSnapshot) {
        if (!finalizingIds.add(dl.id)) return
        repository.updateProgress(
            id = dl.id,
            downloadedBytes = dlSnapshot.downloadedBytes.toLong(),
            totalBytes = dlSnapshot.totalBytes.toLong(),
            speedBps = 0L,
            etaSeconds = 0L,
            activeWorkers = 0,
            optimalWorkers = 0,
            protocol = dlSnapshot.protocol,
            resolvedUrl = dlSnapshot.resolvedUrl,
            etag = dlSnapshot.etag,
            status = DownloadStatus.FINALIZING,
            persistToDb = false
        )
        scope.launch {
            try {
                // Close native FD cleanly before copying/moving staged file into MediaStore
                EngineBridge.removeDownload(dl.id)

                var finalDestUri = dl.destinationUri
                val stagedPath = dl.stagingPath
                if (!stagedPath.isNullOrBlank()) {
                    finalDestUri = fileManager
                        .finalizeStagingToMediaStore(stagedPath, dl.fileName, dl.mimeType)
                        .toString()
                } else if (finalDestUri != null) {
                    try {
                        fileManager.markDownloadComplete(Uri.parse(finalDestUri))
                    } catch (_: Throwable) {}
                }

                repository.updateProgress(
                    id = dl.id,
                    downloadedBytes = dlSnapshot.downloadedBytes.toLong(),
                    totalBytes = dlSnapshot.totalBytes.toLong(),
                    speedBps = 0L,
                    etaSeconds = 0L,
                    activeWorkers = 0,
                    optimalWorkers = 0,
                    protocol = dlSnapshot.protocol,
                    resolvedUrl = dlSnapshot.resolvedUrl,
                    etag = dlSnapshot.etag,
                    destinationUri = finalDestUri,
                    clearStagingPath = true,
                    status = DownloadStatus.COMPLETED,
                    persistToDb = true
                )
            } catch (e: Throwable) {
                repository.updateProgress(
                    id = dl.id,
                    downloadedBytes = dlSnapshot.downloadedBytes.toLong(),
                    totalBytes = dlSnapshot.totalBytes.toLong(),
                    speedBps = 0L,
                    etaSeconds = 0L,
                    activeWorkers = 0,
                    status = DownloadStatus.FAILED,
                    errorMessage = "Storage finalization failed: ${e.message}",
                    persistToDb = true
                )
            } finally {
                finalizingIds.remove(dl.id)
            }
        }
    }

    private fun saveChunkCheckpoint(downloadId: String) {
        val nativeChunks = EngineBridge.getChunksSnapshot(downloadId)
        if (nativeChunks.isEmpty()) return
        val domainChunks = nativeChunks.map { c ->
            Chunk(
                id = "${downloadId}_${c.index}",
                downloadId = downloadId,
                index = c.index.toInt(),
                startOffset = c.startOffset.toLong(),
                endOffset = c.endOffset.toLong(),
                writtenBytes = c.writtenBytes.toLong(),
                isCompleted = c.status == "Completed"
            )
        }
        repository.saveChunksSnapshot(downloadId, domainChunks)
    }

    fun setConcurrencyTier(tier: Int) {
        try {
            EngineBridge.setConcurrencyTier(tier)
        } catch (_: Throwable) {}
        _engineState.value = _engineState.value.copy(configuredConcurrencyTier = tier)
        scope.launch {
            settingsStore.setConcurrencyTier(tier)
        }
    }

    fun setFuseBypassStaging(enabled: Boolean) {
        _engineState.value = _engineState.value.copy(useFuseBypassStaging = enabled)
        scope.launch {
            settingsStore.setFuseBypassEnabled(enabled)
        }
    }

    fun addDownload(
        url: String,
        fileName: String,
        totalBytes: Long,
        concurrencyTier: Int = _engineState.value.configuredConcurrencyTier,
        mimeType: String = "application/octet-stream"
    ) {
        scope.launch {
            val downloadId = UUID.randomUUID().toString()
            var stagingPath: String? = null
            var destUriStr: String? = null
            var rawFdToClose: Int? = null
            try {
                // FUSE-bypass staging needs 2x temporary space (staged .part + MediaStore copy).
                // If disk headroom is tight for a known size, write directly to MediaStore instead.
                val preferStaging = _engineState.value.useFuseBypassStaging
                val useStaging = if (preferStaging && totalBytes > 0L) {
                    val availableBytes = runCatching {
                        StatFs(appContext.filesDir.absolutePath).availableBytes
                    }.getOrDefault(Long.MAX_VALUE)
                    availableBytes >= (totalBytes * 2L + 64L * 1024L * 1024L)
                } else {
                    preferStaging
                }
                val rawFd: Int

                if (useStaging) {
                    val (path, fd) = fileManager.createStagedDestination(downloadId)
                    stagingPath = path
                    rawFd = fd
                } else {
                    val (uri, fd) = fileManager.createDownloadDestination(fileName, mimeType)
                    destUriStr = uri.toString()
                    rawFd = fd
                }
                rawFdToClose = rawFd

                val job = DownloadJob(
                    id = downloadId,
                    originalUrl = url,
                    resolvedUrl = url,
                    fileName = fileName,
                    totalBytes = totalBytes,
                    downloadedBytes = 0L,
                    mimeType = mimeType,
                    stagingPath = stagingPath,
                    destinationUri = destUriStr,
                    status = DownloadStatus.DOWNLOADING,
                    activeWorkers = concurrencyTier.coerceAtMost(8)
                )
                repository.upsertDownload(job)

                EngineBridge.setConcurrencyTier(concurrencyTier)
                DownloadServiceCoordinator.ensureUidtScheduled(appContext, totalBytes)
                powerManager.setDownloadsActive(true)

                rawFdToClose = null // Native FFI takes ownership as soon as it is called.
                EngineBridge.addDownload(
                    downloadId = downloadId,
                    url = url,
                    rawFd = rawFd,
                    totalSize = totalBytes
                )
                EngineBridge.startDownload(downloadId)
            } catch (e: Throwable) {
                rawFdToClose?.let { fd -> runCatching { ParcelFileDescriptor.adoptFd(fd).close() } }
                android.util.Log.e("Jetvee", "Failed to initialize download for $url", e)
                val failedJob = DownloadJob(
                    id = downloadId,
                    originalUrl = url,
                    resolvedUrl = url,
                    fileName = fileName,
                    totalBytes = totalBytes,
                    downloadedBytes = 0L,
                    mimeType = mimeType,
                    stagingPath = stagingPath,
                    destinationUri = destUriStr,
                    status = DownloadStatus.FAILED,
                    errorMessage = e.message ?: e.javaClass.simpleName
                )
                repository.upsertDownload(failedJob)
            }
        }
    }

    fun togglePauseResume(id: String) {
        val job = repository.getDownload(id) ?: return
        scope.launch {
            if (job.status == DownloadStatus.DOWNLOADING) {
                val checkpointReady = try {
                    EngineBridge.pauseDownload(id)
                    true
                } catch (e: Throwable) {
                    repository.updateProgress(
                        id = id,
                        downloadedBytes = job.downloadedBytes,
                        speedBps = 0L,
                        etaSeconds = 0L,
                        activeWorkers = 0,
                        errorMessage = e.message ?: "Could not safely checkpoint this download",
                        status = DownloadStatus.FAILED,
                        persistToDb = true
                    )
                    false
                }
                if (!checkpointReady) return@launch
                saveChunkCheckpoint(id)
                val flushedSnap = runCatching { EngineBridge.getDownloadSnapshot(id) }.getOrNull()
                repository.updateProgress(
                    id = id,
                    downloadedBytes = flushedSnap?.downloadedBytes?.toLong() ?: job.downloadedBytes,
                    totalBytes = flushedSnap?.totalBytes?.toLong(),
                    speedBps = 0L,
                    etaSeconds = flushedSnap?.etaSeconds?.toLong() ?: job.etaSeconds,
                    activeWorkers = 0,
                    status = DownloadStatus.PAUSED,
                    persistToDb = true
                )
            } else if (job.status == DownloadStatus.PAUSED || job.status == DownloadStatus.FAILED) {
                val nativeExists = try {
                    EngineBridge.getDownloadSnapshot(id) != null
                } catch (_: Throwable) {
                    false
                }

                if (!nativeExists) {
                    val existingStagingPath = job.stagingPath
                    val existingDestinationUri = job.destinationUri
                    val savedChunks = repository.loadSavedChunks(id).map { c ->
                        SavedChunkState(
                            index = c.index.toUInt(),
                            startOffset = c.startOffset.toULong(),
                            endOffset = c.endOffset.toULong(),
                            writtenBytes = c.writtenBytes.toULong(),
                            isCompleted = c.isCompleted
                        )
                    }
                    val fd = when {
                        !existingStagingPath.isNullOrBlank() -> fileManager.openExistingStagedFile(existingStagingPath)
                        !existingDestinationUri.isNullOrBlank() -> fileManager.openExistingDestination(existingDestinationUri)
                        else -> null
                    }
                    if (fd != null) {
                        EngineBridge.addDownloadResumable(
                            downloadId = id,
                            url = job.resolvedUrl,
                            rawFd = fd,
                            totalSize = job.totalBytes,
                            savedChunks = savedChunks,
                            etag = job.etag
                        )
                    } else {
                        repository.saveChunksSnapshot(id, emptyList())
                        job.destinationUri?.let { fileManager.deleteFile(it) }
                        val (newPath, newFd) = fileManager.createStagedDestination(id)
                        repository.updateProgress(
                            id = id,
                            downloadedBytes = 0L,
                            speedBps = 0L,
                            etaSeconds = 0L,
                            activeWorkers = 0,
                            stagingPath = newPath,
                            clearDestinationUri = true,
                            persistToDb = true
                        )
                        EngineBridge.addDownload(
                            downloadId = id,
                            url = job.resolvedUrl,
                            rawFd = newFd,
                            totalSize = job.totalBytes
                        )
                    }
                }

                DownloadServiceCoordinator.ensureUidtScheduled(appContext, job.totalBytes)
                powerManager.setDownloadsActive(true)
                try {
                    EngineBridge.startDownload(id)
                } catch (e: Throwable) {
                    repository.updateProgress(
                        id = id,
                        downloadedBytes = job.downloadedBytes,
                        speedBps = 0L,
                        etaSeconds = 0L,
                        activeWorkers = 0,
                        errorMessage = e.message,
                        status = DownloadStatus.FAILED,
                        persistToDb = true
                    )
                    return@launch
                }

                repository.updateProgress(
                    id = id,
                    downloadedBytes = job.downloadedBytes,
                    speedBps = job.speedBps,
                    etaSeconds = job.etaSeconds,
                    activeWorkers = _engineState.value.configuredConcurrencyTier.coerceAtMost(8),
                    status = DownloadStatus.DOWNLOADING,
                    persistToDb = true
                )
            }
        }
    }

    fun pauseAllActiveDownloadsAsync() {
        scope.launch {
            val activeJobs = repository.downloads.value.filter { it.status == DownloadStatus.DOWNLOADING }
            for (job in activeJobs) {
                val checkpointReady = try {
                    EngineBridge.pauseDownload(job.id)
                    true
                } catch (_: Throwable) {
                    false
                }
                if (checkpointReady) saveChunkCheckpoint(job.id)
                val flushedSnap = if (checkpointReady) {
                    runCatching { EngineBridge.getDownloadSnapshot(job.id) }.getOrNull()
                } else null
                repository.updateProgress(
                    id = job.id,
                    downloadedBytes = flushedSnap?.downloadedBytes?.toLong() ?: job.downloadedBytes,
                    totalBytes = flushedSnap?.totalBytes?.toLong(),
                    speedBps = 0L,
                    etaSeconds = flushedSnap?.etaSeconds?.toLong() ?: job.etaSeconds,
                    activeWorkers = 0,
                    errorMessage = if (checkpointReady) null else "Could not safely checkpoint this download",
                    status = if (checkpointReady) DownloadStatus.PAUSED else DownloadStatus.FAILED,
                    persistToDb = true
                )
            }
        }
    }

    fun deleteDownload(id: String, deleteFileFromStorage: Boolean) {
        val job = repository.getDownload(id)
        scope.launch {
            try {
                EngineBridge.removeDownload(id)
            } catch (_: Throwable) {}

            val uriToDelete = if (deleteFileFromStorage) job?.destinationUri else null
            fileManager.deleteFile(uriToDelete, job?.stagingPath)
            repository.removeDownload(id)
        }
    }
}
