package com.vr.jetvee.ui

import android.app.Application
import android.os.ParcelFileDescriptor
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.vr.jetvee.data.local.SettingsStore
import com.vr.jetvee.data.model.Chunk
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import com.vr.jetvee.data.repository.DownloadRepository
import com.vr.jetvee.engine.EngineBridge
import com.vr.jetvee.service.ConnectivityObserver
import com.vr.jetvee.service.DownloadPowerManager
import com.vr.jetvee.service.DownloadServiceCoordinator
import com.vr.jetvee.service.FileManager
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import uniffi.jetvee_engine.SavedChunkState
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

data class DashboardUiState(
    val aggregateSpeedBps: Long = 0L,
    val activeWorkerCount: Int = 0,
    val optimalWorkerCount: Int = 8,
    val configuredConcurrencyTier: Int = 32,
    val bufferPoolUsedMb: Double = 0.0,
    val bufferPoolCapacityMb: Double = 128.0,
    val activeDownloadsCount: Int = 0,
    val protocolMode: String = "HTTP/1.1 Keep-Alive",
    val hedgesTriggered: Int = 0,
    val slowReplacements: Int = 0,
    val isNetworkAvailable: Boolean = true,
    val useFuseBypassStaging: Boolean = true,
    val engineVersion: String = "Initializing...",
    val downloads: List<DownloadJob> = emptyList()
)

class DashboardViewModel @JvmOverloads constructor(
    application: Application,
    private val repository: DownloadRepository = DownloadRepository(application),
    private val fileManager: FileManager = FileManager(application)
) : AndroidViewModel(application) {

    private val settingsStore = SettingsStore(application)
    private val powerManager = DownloadPowerManager(application)
    private val connectivityObserver = ConnectivityObserver(application) {
        try {
            EngineBridge.invalidateDnsCache()
        } catch (_: Throwable) {}
    }

    private val _uiState = MutableStateFlow(DashboardUiState())
    val uiState: StateFlow<DashboardUiState> = _uiState.asStateFlow()

    private val finalizingIds = ConcurrentHashMap.newKeySet<String>()
    private var pollTickCounter = 0

    init {
        try {
            val version = EngineBridge.getEngineVersion()
            _uiState.value = _uiState.value.copy(engineVersion = version)
        } catch (e: Throwable) {
            _uiState.value = _uiState.value.copy(engineVersion = "Native engine offline: ${e.message}")
        }

        // Load persisted preferences from Jetpack DataStore
        viewModelScope.launch {
            val tier = settingsStore.concurrencyTierFlow.first()
            val bypass = settingsStore.fuseBypassEnabledFlow.first()
            try {
                EngineBridge.setConcurrencyTier(tier)
            } catch (_: Throwable) {}
            _uiState.value = _uiState.value.copy(
                configuredConcurrencyTier = tier,
                useFuseBypassStaging = bypass
            )
        }

        // Monitor connectivity & OS UIDT interruption callbacks
        try {
            connectivityObserver.start()
        } catch (_: Throwable) {}

        viewModelScope.launch {
            connectivityObserver.isNetworkAvailable.collect { online ->
                _uiState.value = _uiState.value.copy(isNetworkAvailable = online)
            }
        }

        DownloadServiceCoordinator.onSystemInterruptPause = {
            pauseAllActiveDownloads()
        }

        viewModelScope.launch {
            repository.downloads.collect { list ->
                val active = list.count { it.status == DownloadStatus.DOWNLOADING }
                val aggSpeed = list.filter { it.status == DownloadStatus.DOWNLOADING }.sumOf { it.speedBps }
                val workers = list.filter { it.status == DownloadStatus.DOWNLOADING }.sumOf { it.activeWorkers }

                powerManager.setDownloadsActive(active > 0)
                if (active == 0) {
                    DownloadServiceCoordinator.cancelUidtJob(getApplication())
                }

                _uiState.value = _uiState.value.copy(
                    downloads = list,
                    activeDownloadsCount = active,
                    aggregateSpeedBps = aggSpeed,
                    activeWorkerCount = workers
                )
            }
        }

        // Live 500ms native engine snapshot synchronizer. Chunk checkpoints are written only
        // after the native engine has stopped workers and drained its disk queue.
        viewModelScope.launch(Dispatchers.IO) {
            while (isActive) {
                delay(500)
                pollTickCounter++
                try {
                    val snapshot = EngineBridge.getEngineSnapshot()
                    _uiState.value = _uiState.value.copy(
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
                    for (dl in _uiState.value.downloads) {
                        if (dl.status == DownloadStatus.DOWNLOADING) {
                            val dlSnapshot = EngineBridge.getDownloadSnapshot(dl.id) ?: continue

                            when {
                                dlSnapshot.status == "Failed" -> {
                                    val checkpointReady = runCatching {
                                        EngineBridge.pauseDownload(dl.id)
                                    }.isSuccess
                                    if (checkpointReady) saveChunkCheckpoint(dl.id)
                                    repository.updateProgress(
                                        id = dl.id,
                                        downloadedBytes = dlSnapshot.downloadedBytes.toLong(),
                                        totalBytes = dlSnapshot.totalBytes.toLong(),
                                        speedBps = 0L,
                                        etaSeconds = 0L,
                                        activeWorkers = 0,
                                        optimalWorkers = dlSnapshot.optimalWorkers.toInt(),
                                        protocol = dlSnapshot.protocol,
                                        resolvedUrl = dlSnapshot.resolvedUrl,
                                        etag = dlSnapshot.etag,
                                        errorMessage = dlSnapshot.errorMessage ?: "Download failed",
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

    private fun finalizeCompletedDownload(
        dl: DownloadJob,
        dlSnapshot: uniffi.jetvee_engine.DownloadSnapshot
    ) {
        if (!finalizingIds.add(dl.id)) return
        viewModelScope.launch(Dispatchers.IO) {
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
                        fileManager.markDownloadComplete(android.net.Uri.parse(finalDestUri))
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
        _uiState.value = _uiState.value.copy(configuredConcurrencyTier = tier)
        viewModelScope.launch {
            settingsStore.setConcurrencyTier(tier)
        }
    }

    fun setFuseBypassStaging(enabled: Boolean) {
        _uiState.value = _uiState.value.copy(useFuseBypassStaging = enabled)
        viewModelScope.launch {
            settingsStore.setFuseBypassEnabled(enabled)
        }
    }

    fun addDownload(
        url: String,
        fileName: String,
        totalBytes: Long,
        concurrencyTier: Int = _uiState.value.configuredConcurrencyTier,
        mimeType: String = "application/octet-stream"
    ) {
        viewModelScope.launch(Dispatchers.IO) {
            val downloadId = UUID.randomUUID().toString()
            var stagingPath: String? = null
            var destUriStr: String? = null
            var rawFdToClose: Int? = null
            try {
                val useStaging = _uiState.value.useFuseBypassStaging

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
                DownloadServiceCoordinator.ensureUidtScheduled(getApplication(), totalBytes)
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
        viewModelScope.launch(Dispatchers.IO) {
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
                repository.updateProgress(
                    id = id,
                    downloadedBytes = job.downloadedBytes,
                    speedBps = 0L,
                    etaSeconds = job.etaSeconds,
                    activeWorkers = 0,
                    status = DownloadStatus.PAUSED,
                    persistToDb = true
                )
            } else if (job.status == DownloadStatus.PAUSED || job.status == DownloadStatus.FAILED) {
                // Ensure task is loaded in native engine (handles seamless resume after cold app restart!)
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
                        // If the prior destination disappeared, discard its checkpoints before restarting.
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

                DownloadServiceCoordinator.ensureUidtScheduled(getApplication(), job.totalBytes)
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
                    activeWorkers = _uiState.value.configuredConcurrencyTier.coerceAtMost(8),
                    status = DownloadStatus.DOWNLOADING,
                    persistToDb = true
                )
            }
        }
    }

    private fun pauseAllActiveDownloads() {
        val activeJobs = repository.downloads.value.filter { it.status == DownloadStatus.DOWNLOADING }
        for (job in activeJobs) {
            val checkpointReady = try {
                EngineBridge.pauseDownload(job.id)
                true
            } catch (_: Throwable) {
                false
            }
            if (checkpointReady) saveChunkCheckpoint(job.id)
            repository.updateProgress(
                id = job.id,
                downloadedBytes = job.downloadedBytes,
                speedBps = 0L,
                etaSeconds = job.etaSeconds,
                activeWorkers = 0,
                errorMessage = if (checkpointReady) null else "Could not safely checkpoint this download",
                status = if (checkpointReady) DownloadStatus.PAUSED else DownloadStatus.FAILED,
                persistToDb = true
            )
        }
    }

    fun deleteDownload(id: String, deleteFileFromStorage: Boolean) {
        val job = repository.getDownload(id)
        viewModelScope.launch(Dispatchers.IO) {
            try {
                EngineBridge.removeDownload(id)
            } catch (_: Throwable) {}

            // Always remove incomplete staging .part file; delete finalized MediaStore file only when requested
            val uriToDelete = if (deleteFileFromStorage) job?.destinationUri else null
            fileManager.deleteFile(uriToDelete, job?.stagingPath)
            repository.removeDownload(id)
        }
    }

    fun cancelDownload(id: String) {
        deleteDownload(id, deleteFileFromStorage = false)
    }

    override fun onCleared() {
        connectivityObserver.stop()
        powerManager.release()
        DownloadServiceCoordinator.onSystemInterruptPause = null
        super.onCleared()
    }
}
