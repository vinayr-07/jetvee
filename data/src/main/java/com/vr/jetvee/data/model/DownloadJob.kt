package com.vr.jetvee.data.model

data class DownloadJob(
    val id: String,
    val originalUrl: String,
    val resolvedUrl: String,
    val fileName: String,
    val totalBytes: Long,
    val downloadedBytes: Long,
    val status: DownloadStatus,
    val speedBps: Long = 0,
    val etaSeconds: Long = 0,
    val activeWorkers: Int = 0,
    val optimalWorkers: Int = 0,
    val protocol: String = "HTTP/1.1",
    val mimeType: String = "application/octet-stream",
    val stagingPath: String? = null,
    val destinationUri: String? = null,
    val etag: String? = null,
    val lastModified: String? = null,
    val errorMessage: String? = null,
    val createdAt: Long = System.currentTimeMillis(),
    val completedAt: Long? = null,
    val networkReceivedBytes: Long = downloadedBytes,
    val writerAcceptedBytes: Long = 0L,
    val physicallyWrittenBytes: Long = 0L,
    val durablyCommittedBytes: Long = 0L,
)

enum class DownloadStatus {
    QUEUED,
    DOWNLOADING,
    FINALIZING,
    PAUSED,
    COMPLETED,
    FAILED,
    CANCELLED,
}
