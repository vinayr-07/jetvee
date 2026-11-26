package com.vr.jetvee.data.repository

import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class DownloadRepositoryTest {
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
        assertEquals(1, repository.downloads.value.size)
    }
}
