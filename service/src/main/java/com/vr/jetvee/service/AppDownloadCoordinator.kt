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
import uniffi.jetvee_engine.DurabilityPolicy
import uniffi.jetvee_engine.SavedChunkState
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

data class EngineRuntimeState(
    val aggregateSpeedBps: Long = 0L,
    val activeWorkerCount: Int = 0,
    val optimalWorkerCount: Int = 8,
    val configuredConcurrencyTier: Int = 32,
    val bufferPoolUsedMb: Double = 0.0,
    val bufferPoolCapacityMb: Double = 256.0,
    val activeDownloadsCount: Int = 0,
    val protocolMode: String = "HTTP/1.1 Keep-Alive",
    val hedgesTriggered: Int = 0,
    val slowReplacements: Int = 0,
    val isNetworkAvailable: Boolean = true,
    val networkState: NetworkState = NetworkState(
        status = ConnectivityStatus.ONLINE_VALIDATED,
        hasNetwork = true,
        hasInternetCapability = true,
        isValidated = true,
    ),
    val useFuseBypassStaging: Boolean = true,
    val engineVersion: String = "Initializing...",
)

/**
 * Application-scoped download coordinator managing wake locks, telemetry polling,
 * periodic durable checkpoints, serialized per-download mutations, and verified storage finalization.
 */
class AppDownloadCoordinator private constructor(
    context: Context,
    private val checkpointIntervalMs: Long = DEFAULT_CHECKPOINT_INTERVAL_MS,
) {
    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    val repository = DownloadRepository(appContext, loadImmediately = false)
    private val fileManager = FileManager(appContext)
    private val settingsStore = SettingsStore(appContext)
    private val powerManager = DownloadPowerManager(appContext)
    private val opCoordinator = PerDownloadOperationCoordinator()
    private val connectivityObserver = ConnectivityObserver(appContext) {
        try {
            EngineBridge.invalidateDnsCache()
        } catch (_: Throwable) {}
    }

    private val _engineState = MutableStateFlow(EngineRuntimeState())
    val engineState: StateFlow<EngineRuntimeState> = _engineState.asStateFlow()
    val downloads: StateFlow<List<DownloadJob>> = repository.downloads

    private val finalizingIds = ConcurrentHashMap.newKeySet<String>()
    private val lastCheckpointAtMs = ConcurrentHashMap<String, Long>()
    private val checkpointInFlight = ConcurrentHashMap.newKeySet<String>()

    companion object {
        const val DEFAULT_CHECKPOINT_INTERVAL_MS = 10_000L

        @Volatile
        private var instance: AppDownloadCoordinator? = null

        fun getInstance(context: Context): AppDownloadCoordinator {
            return instance ?: synchronized(this) {
                instance ?: AppDownloadCoordinator(context).also { instance = it }
            }
        }
    }

    init {
        EngineBridge.initialize(appContext)
        try {
            val version = EngineBridge.getEngineVersion()
            val memBudgetMb = EngineBridge.configuredMemoryBudgetMb().toDouble()
            _engineState.value = _engineState.value.copy(
                engineVersion = version,
                bufferPoolCapacityMb = if (memBudgetMb > 0.0) memBudgetMb else 256.0,
            )
        } catch (e: Throwable) {
            _engineState.value = _engineState.value.copy(
                engineVersion = "Native engine offline: ${e.message}"
            )
        }

        // Recover persisted jobs using durably committed state off the main thread
        scope.launch {
            recoverInterruptedDownloads()
            val tier = settingsStore.concurrencyTierFlow.first()
            val bypass = settingsStore.fuseBypassEnabledFlow.first()
            try {
                EngineBridge.setConcurrencyTier(tier)
            } catch (_: Throwable) {}
            _engineState.value = _engineState.value.copy(
                configuredConcurrencyTier = tier,
                useFuseBypassStaging = bypass,
            )
        }

        try {
            connectivityObserver.start()
        } catch (_: Throwable) {}

        scope.launch {
            connectivityObserver.networkState.collect { netState ->
                _engineState.value = _engineState.value.copy(
                    networkState = netState,
                    isNetworkAvailable = netState.isNetworkAvailable,
                )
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
                    activeWorkerCount = workers,
                )
            }
        }

        // Live 500ms UI telemetry loop (purely in-memory; NEVER writes SQLite every 500ms)
        // Durable checkpoints run asynchronously on a configurable interval via flush barriers.
        scope.launch {
            while (isActive) {
                delay(500)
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
                        aggregateSpeedBps = snapshot.aggregateSpeedBps.toLong(),
                    )

                    val nowMs = System.currentTimeMillis()
                    for (dl in repository.downloads.value) {
                        if (dl.status != DownloadStatus.DOWNLOADING) continue
                        val dlSnapshot = EngineBridge.getDownloadSnapshot(dl.id) ?: continue

                        when (dlSnapshot.status) {
                            "Failed" -> handleNativeFailure(dl, dlSnapshot)
                            "Completed" -> finalizeCompletedDownload(dl, dlSnapshot)
                            "Cancelling" -> {}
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
                                    networkReceivedBytes = dlSnapshot.networkReceivedBytes.toLong(),
                                    writerAcceptedBytes = dlSnapshot.writerAcceptedBytes.toLong(),
                                    physicallyWrittenBytes = dlSnapshot.physicallyWrittenBytes.toLong(),
                                    durablyCommittedBytes = dlSnapshot.durablyCommittedBytes.toLong(),
                                    status = DownloadStatus.DOWNLOADING,
                                    persistToDb = false,
                                )
                                maybeSchedulePeriodicCheckpoint(dl.id, nowMs)
                            }
                        }
                    }
                } catch (_: Throwable) {}
            }
        }
    }

    private suspend fun recoverInterruptedDownloads() {
        repository.loadPersistedDownloads()
        val persisted = repository.downloads.value
        for (job in persisted) {
            opCoordinator.withLock(job.id) {
                if (job.status == DownloadStatus.FAILED || job.status == DownloadStatus.PAUSED) {
                    lastCheckpointAtMs.remove(job.id)
                }
            }
        }
    }

    private fun maybeSchedulePeriodicCheckpoint(downloadId: String, nowMs: Long) {
        val last = lastCheckpointAtMs[downloadId] ?: nowMs.also {
            lastCheckpointAtMs[downloadId] = it
        }
        if (nowMs - last < checkpointIntervalMs) return
        if (!checkpointInFlight.add(downloadId)) return

        scope.launch {
            try {
                if (repository.getDownload(downloadId)?.status != DownloadStatus.DOWNLOADING) {
                    return@launch
                }
                val cp = EngineBridge.checkpointDownload(downloadId, DurabilityPolicy.SYNC_DATA)
                val snap = runCatching { EngineBridge.getDownloadSnapshot(downloadId) }.getOrNull()
                val chunks = cp.chunks.map { c ->
                    Chunk(
                        id = "${downloadId}_${c.index}",
                        downloadId = downloadId,
                        index = c.index.toInt(),
                        startOffset = c.startOffset.toLong(),
                        endOffset = c.endOffset.toLong(),
                        writtenBytes = c.writtenBytes.toLong(),
                        isCompleted = c.isCompleted,
                    )
                }
                repository.commitDurableCheckpoint(
                    downloadId = downloadId,
                    durablyCommittedBytes = cp.durablyCommittedBytes.toLong(),
                    totalBytes = snap?.totalBytes?.toLong() ?: 0L,
                    resolvedUrl = snap?.resolvedUrl ?: "",
                    etag = snap?.etag,
                    chunks = chunks,
                )
                lastCheckpointAtMs[downloadId] = System.currentTimeMillis()
            } catch (_: Throwable) {
            } finally {
                checkpointInFlight.remove(downloadId)
            }
        }
    }

    private fun handleNativeFailure(dl: DownloadJob, dlSnapshot: DownloadSnapshot) {
        if (!finalizingIds.add(dl.id)) return
        scope.launch {
            try {
                opCoordinator.withLock(dl.id) {
                    val current = repository.getDownload(dl.id) ?: return@withLock
                    if (current.status != DownloadStatus.DOWNLOADING) return@withLock

                    val checkpoint = runCatching {
                        EngineBridge.pauseDownload(dl.id)
                        commitDurableCheckpointFromEngine(dl.id)
                    }.getOrNull()

                    val finalSnap = runCatching { EngineBridge.getDownloadSnapshot(dl.id) }.getOrNull()
                        ?: dlSnapshot
                    val durableBytes = checkpoint?.durablyCommittedBytes?.toLong()
                        ?: finalSnap.durablyCommittedBytes.toLong()

                    repository.updateProgress(
                        id = dl.id,
                        downloadedBytes = durableBytes,
                        totalBytes = finalSnap.totalBytes.toLong(),
                        speedBps = 0L,
                        etaSeconds = 0L,
                        activeWorkers = 0,
                        optimalWorkers = finalSnap.optimalWorkers.toInt(),
                        protocol = finalSnap.protocol,
                        resolvedUrl = finalSnap.resolvedUrl,
                        etag = finalSnap.etag,
                        networkReceivedBytes = finalSnap.networkReceivedBytes.toLong(),
                        writerAcceptedBytes = finalSnap.writerAcceptedBytes.toLong(),
                        physicallyWrittenBytes = finalSnap.physicallyWrittenBytes.toLong(),
                        durablyCommittedBytes = durableBytes,
                        errorMessage = finalSnap.errorMessage ?: "Download failed",
                        status = DownloadStatus.FAILED,
                        persistToDb = true,
                    )
                }
            } finally {
                finalizingIds.remove(dl.id)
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
            networkReceivedBytes = dlSnapshot.networkReceivedBytes.toLong(),
            writerAcceptedBytes = dlSnapshot.writerAcceptedBytes.toLong(),
            physicallyWrittenBytes = dlSnapshot.physicallyWrittenBytes.toLong(),
            durablyCommittedBytes = dlSnapshot.durablyCommittedBytes.toLong(),
            status = DownloadStatus.FINALIZING,
            persistToDb = false,
        )

        scope.launch {
            try {
                opCoordinator.withLock(dl.id) {
                    val latest = repository.getDownload(dl.id) ?: return@withLock
                    if (latest.status == DownloadStatus.CANCELLED || latest.status == DownloadStatus.COMPLETED) {
                        return@withLock
                    }

                    // Persist durable checkpoint first so crash recovery has full committed chunks
                    val cp = runCatching { commitDurableCheckpointFromEngine(dl.id) }.getOrNull()

                    // Must close/remove native task cleanly BEFORE moving or deleting staging file
                    EngineBridge.removeDownload(dl.id, DurabilityPolicy.SYNC_DATA)

                    val expectedTotal = dlSnapshot.totalBytes.toLong()
                        .let { if (it > 0L) it else latest.totalBytes }
                    val stagedPath = latest.stagingPath
                    val existingDestUri = latest.destinationUri

                    val outcome: FinalizationOutcome = when {
                        !stagedPath.isNullOrBlank() -> fileManager.finalizeStagingToMediaStore(
                            stagingPath = stagedPath,
                            fileName = latest.fileName,
                            mimeType = latest.mimeType,
                            expectedTotalBytes = expectedTotal,
                        )
                        !existingDestUri.isNullOrBlank() -> fileManager.markDownloadComplete(
                            uri = Uri.parse(existingDestUri),
                            expectedSizeBytes = expectedTotal,
                        )
                        else -> FinalizationOutcome.Failure(
                            reason = "No staging path or destination URI to finalize",
                            recoverableStagingPreserved = false,
                        )
                    }

                    when (outcome) {
                        is FinalizationOutcome.Success -> {
                            lastCheckpointAtMs.remove(dl.id)
                            val verifiedTotal = if (outcome.verifiedSizeBytes > 0L) {
                                outcome.verifiedSizeBytes
                            } else {
                                expectedTotal
                            }
                            repository.updateProgress(
                                id = dl.id,
                                downloadedBytes = verifiedTotal,
                                totalBytes = verifiedTotal,
                                speedBps = 0L,
                                etaSeconds = 0L,
                                activeWorkers = 0,
                                optimalWorkers = 0,
                                protocol = dlSnapshot.protocol,
                                resolvedUrl = dlSnapshot.resolvedUrl,
                                etag = dlSnapshot.etag,
                                destinationUri = outcome.destinationUriString,
                                clearStagingPath = true,
                                networkReceivedBytes = verifiedTotal,
                                writerAcceptedBytes = verifiedTotal,
                                physicallyWrittenBytes = verifiedTotal,
                                durablyCommittedBytes = verifiedTotal,
                                status = DownloadStatus.COMPLETED,
                                persistToDb = true,
                            )
                        }
                        is FinalizationOutcome.Failure -> {
                            val durable = cp?.durablyCommittedBytes?.toLong()
                                ?: dlSnapshot.durablyCommittedBytes.toLong()
                            // Preserve recoverable stagingPath when finalization fails!
                            repository.updateProgress(
                                id = dl.id,
                                downloadedBytes = durable,
                                totalBytes = expectedTotal,
                                speedBps = 0L,
                                etaSeconds = 0L,
                                activeWorkers = 0,
                                durablyCommittedBytes = durable,
                                clearStagingPath = !outcome.recoverableStagingPreserved,
                                status = DownloadStatus.FAILED,
                                errorMessage = "Storage finalization failed: ${outcome.reason}",
                                persistToDb = true,
                            )
                        }
                    }
                }
            } catch (e: Throwable) {
                repository.updateProgress(
                    id = dl.id,
                    downloadedBytes = dlSnapshot.durablyCommittedBytes.toLong(),
                    totalBytes = dlSnapshot.totalBytes.toLong(),
                    speedBps = 0L,
                    etaSeconds = 0L,
                    activeWorkers = 0,
                    durablyCommittedBytes = dlSnapshot.durablyCommittedBytes.toLong(),
                    status = DownloadStatus.FAILED,
                    errorMessage = "Finalization failed: ${e.message}",
                    persistToDb = true,
                )
            } finally {
                finalizingIds.remove(dl.id)
            }
        }
    }

    private fun commitDurableCheckpointFromEngine(downloadId: String): uniffi.jetvee_engine.CheckpointResult {
        val cp = EngineBridge.checkpointDownload(downloadId, DurabilityPolicy.SYNC_DATA)
        val snap = runCatching { EngineBridge.getDownloadSnapshot(downloadId) }.getOrNull()
        val domainChunks = cp.chunks.map { c ->
            Chunk(
                id = "${downloadId}_${c.index}",
                downloadId = downloadId,
                index = c.index.toInt(),
                startOffset = c.startOffset.toLong(),
                endOffset = c.endOffset.toLong(),
                writtenBytes = c.writtenBytes.toLong(),
                isCompleted = c.isCompleted,
            )
        }
        repository.commitDurableCheckpoint(
            downloadId = downloadId,
            durablyCommittedBytes = cp.durablyCommittedBytes.toLong(),
            totalBytes = snap?.totalBytes?.toLong() ?: 0L,
            resolvedUrl = snap?.resolvedUrl ?: "",
            etag = snap?.etag,
            chunks = domainChunks,
        )
        return cp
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
        mimeType: String = "application/octet-stream",
    ) {
        val downloadId = UUID.randomUUID().toString()
        val safeFileName = FilenameSanitizer.sanitizeFilename(fileName)
        scope.launch {
            opCoordinator.withLock(downloadId) {
                var stagingPath: String? = null
                var destUriStr: String? = null
                var pfd: ParcelFileDescriptor? = null
                var ownershipTransferred = false
                try {
                    val preferStaging = _engineState.value.useFuseBypassStaging
                    val useStaging = if (preferStaging && totalBytes > 0L) {
                        val availableBytes = runCatching {
                            StatFs(appContext.filesDir.absolutePath).availableBytes
                        }.getOrDefault(Long.MAX_VALUE)
                        availableBytes >= (totalBytes * 2L + 64L * 1024L * 1024L)
                    } else {
                        preferStaging
                    }

                    if (useStaging) {
                        val (path, openedPfd) = fileManager.createStagedDestination(downloadId)
                        stagingPath = path
                        pfd = openedPfd
                    } else {
                        val (uri, openedPfd) = fileManager.createDownloadDestination(safeFileName, mimeType)
                        destUriStr = uri.toString()
                        pfd = openedPfd
                    }

                    val job = DownloadJob(
                        id = downloadId,
                        originalUrl = url,
                        resolvedUrl = url,
                        fileName = safeFileName,
                        totalBytes = totalBytes,
                        downloadedBytes = 0L,
                        mimeType = mimeType,
                        stagingPath = stagingPath,
                        destinationUri = destUriStr,
                        status = DownloadStatus.DOWNLOADING,
                        activeWorkers = concurrencyTier.coerceAtMost(8),
                    )
                    repository.upsertDownload(job)

                    EngineBridge.setConcurrencyTier(concurrencyTier)
                    DownloadServiceCoordinator.ensureUidtScheduled(appContext, totalBytes)
                    powerManager.setDownloadsActive(true)

                    val descriptorToTransfer = pfd ?: throw IllegalStateException("Missing destination descriptor")
                    pfd = null
                    EngineBridge.addDownload(
                        downloadId = downloadId,
                        url = url,
                        pfd = descriptorToTransfer,
                        totalSize = totalBytes,
                    )
                    ownershipTransferred = true
                    EngineBridge.startDownload(downloadId)
                    lastCheckpointAtMs[downloadId] = System.currentTimeMillis()
                } catch (e: Throwable) {
                    pfd?.let { leftover -> runCatching { leftover.close() } }
                    if (ownershipTransferred) {
                        runCatching { EngineBridge.removeDownload(downloadId) }
                    }
                    android.util.Log.e("Jetvee", "Failed to initialize download for $url", e)
                    val failedJob = DownloadJob(
                        id = downloadId,
                        originalUrl = url,
                        resolvedUrl = url,
                        fileName = safeFileName,
                        totalBytes = totalBytes,
                        downloadedBytes = 0L,
                        mimeType = mimeType,
                        stagingPath = stagingPath,
                        destinationUri = destUriStr,
                        status = DownloadStatus.FAILED,
                        errorMessage = e.message ?: e.javaClass.simpleName,
                    )
                    repository.upsertDownload(failedJob)
                }
            }
        }
    }

    fun togglePauseResume(id: String) {
        scope.launch {
            opCoordinator.withLock(id) {
                val job = repository.getDownload(id) ?: return@withLock
                if (job.status == DownloadStatus.DOWNLOADING) {
                    val cp = try {
                        EngineBridge.pauseDownload(id)
                        commitDurableCheckpointFromEngine(id)
                    } catch (e: Throwable) {
                        repository.updateProgress(
                            id = id,
                            downloadedBytes = job.durablyCommittedBytes,
                            speedBps = 0L,
                            etaSeconds = 0L,
                            activeWorkers = 0,
                            errorMessage = e.message ?: "Could not safely checkpoint this download",
                            status = DownloadStatus.FAILED,
                            persistToDb = true,
                        )
                        return@withLock
                    }
                    val flushedSnap = runCatching { EngineBridge.getDownloadSnapshot(id) }.getOrNull()
                    val durableBytes = cp.durablyCommittedBytes.toLong()
                    repository.updateProgress(
                        id = id,
                        downloadedBytes = durableBytes,
                        totalBytes = flushedSnap?.totalBytes?.toLong(),
                        speedBps = 0L,
                        etaSeconds = flushedSnap?.etaSeconds?.toLong() ?: job.etaSeconds,
                        activeWorkers = 0,
                        networkReceivedBytes = flushedSnap?.networkReceivedBytes?.toLong(),
                        writerAcceptedBytes = flushedSnap?.writerAcceptedBytes?.toLong(),
                        physicallyWrittenBytes = flushedSnap?.physicallyWrittenBytes?.toLong(),
                        durablyCommittedBytes = durableBytes,
                        status = DownloadStatus.PAUSED,
                        persistToDb = true,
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
                                isCompleted = c.isCompleted,
                            )
                        }
                        val openedPfd = when {
                            !existingStagingPath.isNullOrBlank() ->
                                runCatching { fileManager.openExistingStagedFile(existingStagingPath) }.getOrNull()
                            !existingDestinationUri.isNullOrBlank() ->
                                fileManager.openExistingDestination(existingDestinationUri)
                            else -> null
                        }

                        var pendingPfd: ParcelFileDescriptor? = openedPfd
                        try {
                            if (pendingPfd != null) {
                                val transferPfd = pendingPfd
                                pendingPfd = null
                                EngineBridge.addDownloadResumable(
                                    downloadId = id,
                                    url = job.resolvedUrl,
                                    pfd = transferPfd,
                                    totalSize = job.totalBytes,
                                    savedChunks = savedChunks,
                                    etag = job.etag,
                                )
                            } else {
                                repository.saveChunksSnapshot(id, emptyList())
                                job.destinationUri?.let { fileManager.deleteFile(it) }
                                val (newPath, newPfd) = fileManager.createStagedDestination(id)
                                pendingPfd = newPfd
                                repository.updateProgress(
                                    id = id,
                                    downloadedBytes = 0L,
                                    speedBps = 0L,
                                    etaSeconds = 0L,
                                    activeWorkers = 0,
                                    stagingPath = newPath,
                                    clearDestinationUri = true,
                                    durablyCommittedBytes = 0L,
                                    persistToDb = true,
                                )
                                val transferPfd = pendingPfd
                                pendingPfd = null
                                EngineBridge.addDownload(
                                    downloadId = id,
                                    url = job.resolvedUrl,
                                    pfd = transferPfd,
                                    totalSize = job.totalBytes,
                                )
                            }
                        } catch (e: Throwable) {
                            pendingPfd?.let { leftover -> runCatching { leftover.close() } }
                            repository.updateProgress(
                                id = id,
                                downloadedBytes = job.durablyCommittedBytes,
                                speedBps = 0L,
                                etaSeconds = 0L,
                                activeWorkers = 0,
                                errorMessage = e.message ?: "Failed to reopen download target",
                                status = DownloadStatus.FAILED,
                                persistToDb = true,
                            )
                            return@withLock
                        }
                    }

                    DownloadServiceCoordinator.ensureUidtScheduled(appContext, job.totalBytes)
                    powerManager.setDownloadsActive(true)
                    try {
                        EngineBridge.startDownload(id)
                    } catch (e: Throwable) {
                        repository.updateProgress(
                            id = id,
                            downloadedBytes = job.durablyCommittedBytes,
                            speedBps = 0L,
                            etaSeconds = 0L,
                            activeWorkers = 0,
                            errorMessage = e.message,
                            status = DownloadStatus.FAILED,
                            persistToDb = true,
                        )
                        return@withLock
                    }

                    lastCheckpointAtMs[id] = System.currentTimeMillis()
                    repository.updateProgress(
                        id = id,
                        downloadedBytes = job.durablyCommittedBytes.takeIf { it > 0L } ?: job.downloadedBytes,
                        speedBps = 0L,
                        etaSeconds = job.etaSeconds,
                        activeWorkers = _engineState.value.configuredConcurrencyTier.coerceAtMost(8),
                        status = DownloadStatus.DOWNLOADING,
                        persistToDb = true,
                    )
                }
            }
        }
    }

    fun pauseAllActiveDownloadsAsync() {
        scope.launch {
            val activeJobs = repository.downloads.value.filter { it.status == DownloadStatus.DOWNLOADING }
            for (job in activeJobs) {
                opCoordinator.withLock(job.id) {
                    val latest = repository.getDownload(job.id) ?: return@withLock
                    if (latest.status != DownloadStatus.DOWNLOADING) return@withLock
                    val cp = try {
                        EngineBridge.pauseDownload(job.id)
                        commitDurableCheckpointFromEngine(job.id)
                    } catch (e: Throwable) {
                        repository.updateProgress(
                            id = job.id,
                            downloadedBytes = latest.durablyCommittedBytes,
                            speedBps = 0L,
                            etaSeconds = 0L,
                            activeWorkers = 0,
                            errorMessage = e.message ?: "Could not safely checkpoint this download",
                            status = DownloadStatus.FAILED,
                            persistToDb = true,
                        )
                        return@withLock
                    }
                    val flushedSnap = runCatching { EngineBridge.getDownloadSnapshot(job.id) }.getOrNull()
                    val durableBytes = cp.durablyCommittedBytes.toLong()
                    repository.updateProgress(
                        id = job.id,
                        downloadedBytes = durableBytes,
                        totalBytes = flushedSnap?.totalBytes?.toLong(),
                        speedBps = 0L,
                        etaSeconds = flushedSnap?.etaSeconds?.toLong() ?: latest.etaSeconds,
                        activeWorkers = 0,
                        durablyCommittedBytes = durableBytes,
                        errorMessage = null,
                        status = DownloadStatus.PAUSED,
                        persistToDb = true,
                    )
                }
            }
        }
    }

    /**
     * Enforces native-first race-safe deletion: deletes associated files and database records
     * ONLY after native engine worker/supervisor quiescence, flush, sync, and unregistration succeed.
     * Native removal errors are never swallowed.
     */
    fun deleteDownload(id: String, deleteFileFromStorage: Boolean) {
        scope.launch {
            opCoordinator.withLock(id) {
                val job = repository.getDownload(id)
                try {
                    EngineBridge.removeDownload(id, DurabilityPolicy.SYNC_DATA)
                } catch (e: Throwable) {
                    android.util.Log.e("Jetvee", "Native removal failed for $id", e)
                    if (job != null) {
                        repository.updateProgress(
                            id = id,
                            downloadedBytes = job.durablyCommittedBytes,
                            speedBps = 0L,
                            etaSeconds = 0L,
                            activeWorkers = 0,
                            status = DownloadStatus.FAILED,
                            errorMessage = "Native cleanup failed before delete: ${e.message}",
                            persistToDb = true,
                        )
                    }
                    return@withLock
                }

                lastCheckpointAtMs.remove(id)
                val uriToDelete = if (deleteFileFromStorage) job?.destinationUri else null
                fileManager.deleteFile(uriToDelete, job?.stagingPath)
                repository.removeDownload(id)
            }
        }
    }
}
