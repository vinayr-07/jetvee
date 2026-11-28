package com.vr.jetvee.data.repository

import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class DownloadRepositoryTest {
    private fun sampleJob(
        id: String,
        createdAt: Long = 1000L,
        status: DownloadStatus = DownloadStatus.DOWNLOADING,
        errorMessage: String? = null
    ) = DownloadJob(
        id = id,
        originalUrl = "https://example.test/$id.bin",
        resolvedUrl = "https://example.test/$id.bin",
        fileName = "$id.bin",
        totalBytes = 1000L,
        downloadedBytes = 0L,
        status = status,
        errorMessage = errorMessage,
        createdAt = createdAt
    )

    @Test
    fun updateProgressCanClearFinalizedStoragePaths() {
        val repository = DownloadRepository()
        repository.upsertDownload(
            DownloadJob(
                id = "download-1",
                originalUrl = "https://example.test/file.bin",
                resolvedUrl = "https://example.test/file.bin",
                fileName = "file.bin",
                totalBytes = 100,
                downloadedBytes = 100,
                stagingPath = "/private/staging/file.part",
                destinationUri = "content://downloads/1",
                status = DownloadStatus.DOWNLOADING
            )
        )

        repository.updateProgress(
            id = "download-1",
            downloadedBytes = 100,
            speedBps = 0,
            etaSeconds = 0,
            activeWorkers = 0,
            status = DownloadStatus.COMPLETED,
            clearStagingPath = true
        )

        val saved = repository.getDownload("download-1")!!
        assertNull(saved.stagingPath)
        assertEquals("content://downloads/1", saved.destinationUri)
        assertEquals(DownloadStatus.COMPLETED, saved.status)
        assertNotNull(saved.completedAt)
        assertEquals(1, repository.downloads.value.size)
    }

    @Test
    fun upsertDownloadSortsNewestFirst() {
        val repository = DownloadRepository()
        repository.upsertDownload(sampleJob("old", createdAt = 100L))
        repository.upsertDownload(sampleJob("new", createdAt = 300L))
        repository.upsertDownload(sampleJob("mid", createdAt = 200L))

        assertEquals(listOf("new", "mid", "old"), repository.downloads.value.map { it.id })
    }

    @Test
    fun updateProgressToDownloadingClearsStaleErrorMessage() {
        val repository = DownloadRepository()
        repository.upsertDownload(
            sampleJob("dl-err", status = DownloadStatus.FAILED, errorMessage = "Timeout")
        )

        repository.updateProgress(
            id = "dl-err",
            downloadedBytes = 250L,
            speedBps = 1024L,
            etaSeconds = 5L,
            activeWorkers = 8,
            status = DownloadStatus.DOWNLOADING
        )

        val updated = repository.getDownload("dl-err")!!
        assertEquals(DownloadStatus.DOWNLOADING, updated.status)
        assertNull(updated.errorMessage)
        assertEquals(8, updated.activeWorkers)
    }

    @Test
    fun updateProgressCanClearDestinationUri() {
        val repository = DownloadRepository()
        repository.upsertDownload(
            sampleJob("dl-uri").copy(destinationUri = "content://downloads/old")
        )

        repository.updateProgress(
            id = "dl-uri",
            downloadedBytes = 0L,
            speedBps = 0L,
            etaSeconds = 0L,
            activeWorkers = 0,
            stagingPath = "/private/staging/dl-uri.part",
            clearDestinationUri = true
        )

        val updated = repository.getDownload("dl-uri")!!
        assertNull(updated.destinationUri)
        assertEquals("/private/staging/dl-uri.part", updated.stagingPath)
    }

    @Test
    fun removeDownloadDeletesFromMapAndFlow() {
        val repository = DownloadRepository()
        repository.upsertDownload(sampleJob("dl-1"))
        repository.upsertDownload(sampleJob("dl-2"))

        repository.removeDownload("dl-1")

        assertNull(repository.getDownload("dl-1"))
        assertEquals(listOf("dl-2"), repository.downloads.value.map { it.id })
        assertTrue(repository.loadSavedChunks("dl-1").isEmpty())
    }
}
