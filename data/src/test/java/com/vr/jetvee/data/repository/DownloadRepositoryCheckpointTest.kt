package com.vr.jetvee.data.repository

import com.vr.jetvee.data.local.DownloadPersistence
import com.vr.jetvee.data.model.Chunk
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import org.junit.Assert.assertEquals
import org.junit.Test

private class FakeDownloadPersistence : DownloadPersistence {
    val storedJobs = LinkedHashMap<String, DownloadJob>()
    val storedChunks = LinkedHashMap<String, List<Chunk>>()
    var upsertCount = 0
    var checkpointCount = 0

    override fun loadAllDownloads(): List<DownloadJob> {
        return storedJobs.values.map { job ->
            val interrupted = job.status == DownloadStatus.DOWNLOADING || job.status == DownloadStatus.FINALIZING
            if (interrupted) {
                // Mirror DownloadDatabaseHelper crash-recovery rule: use ONLY durablyCommittedBytes
                job.copy(
                    status = DownloadStatus.PAUSED,
                    downloadedBytes = job.durablyCommittedBytes,
                    networkReceivedBytes = job.durablyCommittedBytes,
                    writerAcceptedBytes = job.durablyCommittedBytes,
                    physicallyWrittenBytes = job.durablyCommittedBytes,
                )
            } else {
                job
            }
        }
    }

    override fun upsertDownload(job: DownloadJob) {
        upsertCount++
        storedJobs[job.id] = job
    }

    override fun deleteDownload(id: String) {
        storedJobs.remove(id)
        storedChunks.remove(id)
    }

    override fun saveChunks(downloadId: String, chunks: List<Chunk>) {
        storedChunks[downloadId] = chunks
    }

    override fun saveDownloadCheckpoint(
        downloadId: String,
        durablyCommittedBytes: Long,
        totalBytes: Long,
        resolvedUrl: String,
        etag: String?,
        chunks: List<Chunk>,
    ) {
        checkpointCount++
        storedJobs[downloadId]?.let { existing ->
            storedJobs[downloadId] = existing.copy(
                durablyCommittedBytes = durablyCommittedBytes,
                downloadedBytes = durablyCommittedBytes,
                totalBytes = if (totalBytes > 0L) totalBytes else existing.totalBytes,
                resolvedUrl = resolvedUrl,
                etag = etag ?: existing.etag,
            )
        }
        storedChunks[downloadId] = chunks
    }

    override fun loadChunks(downloadId: String): List<Chunk> = storedChunks[downloadId].orEmpty()
}

class DownloadRepositoryCheckpointTest {

    @Test
    fun uiTelemetryRefreshDoesNotWriteSqliteWhileDurableCheckpointCommitsTransactionally() {
        val fakeDb = FakeDownloadPersistence()
        val repo = DownloadRepository(fakeDb, loadImmediately = false)

        val initial = DownloadJob(
            id = "dl-1",
            originalUrl = "https://cdn.example/big.bin",
            resolvedUrl = "https://cdn.example/big.bin",
            fileName = "big.bin",
            totalBytes = 10_000_000L,
            downloadedBytes = 0L,
            status = DownloadStatus.DOWNLOADING,
        )
        repo.upsertDownload(initial)
        assertEquals(1, fakeDb.upsertCount)

        // Simulate 20 x 500ms telemetry refreshes while downloading
        repeat(20) { tick ->
            repo.updateProgress(
                id = "dl-1",
                downloadedBytes = (tick + 1) * 200_000L,
                speedBps = 50_000_000L,
                etaSeconds = 2L,
                activeWorkers = 16,
                networkReceivedBytes = (tick + 1) * 200_000L,
                writerAcceptedBytes = tick * 180_000L,
                physicallyWrittenBytes = tick * 150_000L,
                durablyCommittedBytes = 0L,
                status = DownloadStatus.DOWNLOADING,
                persistToDb = false,
            )
        }

        // Critical: 500ms telemetry updates must NOT spam SQLite
        assertEquals(1, fakeDb.upsertCount)
        assertEquals(0, fakeDb.checkpointCount)
        val live = repo.getDownload("dl-1")!!
        assertEquals(4_000_000L, live.networkReceivedBytes)
        assertEquals(0L, live.durablyCommittedBytes)

        // Explicit durable checkpoint persists transactionally
        val durableChunks = listOf(
            Chunk("dl-1_0", "dl-1", 0, 0L, 1_999_999L, 2_000_000L, true),
            Chunk("dl-1_1", "dl-1", 1, 2_000_000L, 3_999_999L, 500_000L, false),
        )
        repo.commitDurableCheckpoint(
            downloadId = "dl-1",
            durablyCommittedBytes = 2_500_000L,
            totalBytes = 10_000_000L,
            resolvedUrl = "https://cdn.example/big.bin",
            etag = "\"v1\"",
            chunks = durableChunks,
        )
        assertEquals(1, fakeDb.checkpointCount)
        assertEquals(2_500_000L, repo.getDownload("dl-1")!!.durablyCommittedBytes)

        // Simulated process restart after abrupt kill recovers STRICTLY durable bytes (2.5 MB),
        // never un-committed in-memory network bytes (4.0 MB)
        val restartedRepo = DownloadRepository(fakeDb, loadImmediately = true)
        val recovered = restartedRepo.getDownload("dl-1")!!
        assertEquals(DownloadStatus.PAUSED, recovered.status)
        assertEquals(2_500_000L, recovered.downloadedBytes)
        assertEquals(2_500_000L, recovered.durablyCommittedBytes)
        assertEquals(2, restartedRepo.loadSavedChunks("dl-1").size)
    }
}
