package com.vr.jetvee.data.repository

import android.content.Context
import com.vr.jetvee.data.local.DownloadDatabaseHelper
import com.vr.jetvee.data.model.Chunk
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.util.concurrent.ConcurrentHashMap

class DownloadRepository(
    context: Context? = null,
    loadImmediately: Boolean = true
) {
    private val db: DownloadDatabaseHelper? = context?.let { DownloadDatabaseHelper(it) }
    private val jobsMap = ConcurrentHashMap<String, DownloadJob>()

    private val _downloads = MutableStateFlow<List<DownloadJob>>(emptyList())
    val downloads: StateFlow<List<DownloadJob>> = _downloads.asStateFlow()

    init {
        if (loadImmediately) {
            loadPersistedDownloads()
        }
    }

    fun loadPersistedDownloads() {
        val loaded = db?.loadAllDownloads().orEmpty()
        if (loaded.isNotEmpty()) {
            for (job in loaded) {
                jobsMap.putIfAbsent(job.id, job)
            }
            _downloads.value = jobsMap.values.toList().sortedByDescending { it.createdAt }
        }
    }

    fun upsertDownload(job: DownloadJob) {
        jobsMap[job.id] = job
        _downloads.value = jobsMap.values.toList().sortedByDescending { it.createdAt }
        try {
            db?.upsertDownload(job)
        } catch (_: Throwable) {}
    }

    fun getDownload(id: String): DownloadJob? = jobsMap[id]

    fun updateProgress(
        id: String,
        downloadedBytes: Long,
        totalBytes: Long? = null,
        speedBps: Long,
        etaSeconds: Long,
        activeWorkers: Int,
        optimalWorkers: Int = 0,
        protocol: String? = null,
        resolvedUrl: String? = null,
        etag: String? = null,
        destinationUri: String? = null,
        stagingPath: String? = null,
        clearDestinationUri: Boolean = false,
        clearStagingPath: Boolean = false,
        errorMessage: String? = null,
        status: DownloadStatus? = null,
        persistToDb: Boolean = false
    ) {
        jobsMap[id]?.let { current ->
            val updated = current.copy(
                downloadedBytes = downloadedBytes,
                totalBytes = if (totalBytes != null && totalBytes > 0) totalBytes else current.totalBytes,
                speedBps = speedBps,
                etaSeconds = etaSeconds,
                activeWorkers = activeWorkers,
                optimalWorkers = if (optimalWorkers > 0) optimalWorkers else current.optimalWorkers,
                protocol = protocol ?: current.protocol,
                resolvedUrl = resolvedUrl ?: current.resolvedUrl,
                etag = etag ?: current.etag,
                destinationUri = if (clearDestinationUri) null else destinationUri ?: current.destinationUri,
                stagingPath = if (clearStagingPath) null else stagingPath ?: current.stagingPath,
                errorMessage = errorMessage ?: if (status == DownloadStatus.DOWNLOADING) null else current.errorMessage,
                status = status ?: current.status,
                completedAt = if (status == DownloadStatus.COMPLETED && current.completedAt == null) {
                    System.currentTimeMillis()
                } else {
                    current.completedAt
                }
            )
            jobsMap[id] = updated
            _downloads.value = jobsMap.values.toList().sortedByDescending { it.createdAt }
            if (persistToDb || status == DownloadStatus.COMPLETED || status == DownloadStatus.PAUSED || status == DownloadStatus.FAILED) {
                try {
                    db?.upsertDownload(updated)
                } catch (_: Throwable) {}
            }
        }
    }

    fun saveChunksSnapshot(downloadId: String, chunks: List<Chunk>) {
        try {
            db?.saveChunks(downloadId, chunks)
        } catch (_: Throwable) {}
    }

    fun loadSavedChunks(downloadId: String): List<Chunk> {
        return try {
            db?.loadChunks(downloadId).orEmpty()
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun removeDownload(id: String) {
        jobsMap.remove(id)
        _downloads.value = jobsMap.values.toList().sortedByDescending { it.createdAt }
        try {
            db?.deleteDownload(id)
        } catch (_: Throwable) {}
    }
}
