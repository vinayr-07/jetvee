package com.vr.jetvee.data.local

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import com.vr.jetvee.data.model.Chunk
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus

class DownloadDatabaseHelper(context: Context) :
    SQLiteOpenHelper(context.applicationContext, DATABASE_NAME, null, DATABASE_VERSION) {

    init {
        setWriteAheadLoggingEnabled(true)
    }

    companion object {
        private const val DATABASE_NAME = "jetvee_downloads.db"
        private const val DATABASE_VERSION = 1

        private const val TABLE_DOWNLOADS = "downloads"
        private const val TABLE_CHUNKS = "chunks"
    }

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS $TABLE_DOWNLOADS (
                id TEXT PRIMARY KEY,
                original_url TEXT NOT NULL,
                resolved_url TEXT NOT NULL,
                file_name TEXT NOT NULL,
                mime_type TEXT NOT NULL,
                total_bytes INTEGER NOT NULL,
                downloaded_bytes INTEGER NOT NULL,
                status TEXT NOT NULL,
                staging_path TEXT,
                destination_uri TEXT,
                etag TEXT,
                last_modified TEXT,
                error_message TEXT,
                created_at INTEGER NOT NULL,
                completed_at INTEGER
            )
            """.trimIndent()
        )

        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS $TABLE_CHUNKS (
                download_id TEXT NOT NULL,
                chunk_index INTEGER NOT NULL,
                start_offset INTEGER NOT NULL,
                end_offset INTEGER NOT NULL,
                written_bytes INTEGER NOT NULL,
                is_completed INTEGER NOT NULL,
                PRIMARY KEY (download_id, chunk_index)
            )
            """.trimIndent()
        )
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        db.execSQL("DROP TABLE IF EXISTS $TABLE_CHUNKS")
        db.execSQL("DROP TABLE IF EXISTS $TABLE_DOWNLOADS")
        onCreate(db)
    }

    @Synchronized
    fun loadAllDownloads(): List<DownloadJob> {
        val list = mutableListOf<DownloadJob>()
        readableDatabase.rawQuery(
            "SELECT * FROM $TABLE_DOWNLOADS ORDER BY created_at DESC",
            null
        ).use { cursor ->
            while (cursor.moveToNext()) {
                val rawStatus = runCatching {
                    DownloadStatus.valueOf(cursor.getString(cursor.getColumnIndexOrThrow("status")))
                }.getOrDefault(DownloadStatus.PAUSED)
                // Downloads that were active before process termination recover safely in PAUSED state
                val normalizedStatus = if (rawStatus == DownloadStatus.DOWNLOADING || rawStatus == DownloadStatus.FINALIZING) {
                    DownloadStatus.PAUSED
                } else {
                    rawStatus
                }

                list.add(
                    DownloadJob(
                        id = cursor.getString(cursor.getColumnIndexOrThrow("id")),
                        originalUrl = cursor.getString(cursor.getColumnIndexOrThrow("original_url")),
                        resolvedUrl = cursor.getString(cursor.getColumnIndexOrThrow("resolved_url")),
                        fileName = cursor.getString(cursor.getColumnIndexOrThrow("file_name")),
                        mimeType = cursor.getString(cursor.getColumnIndexOrThrow("mime_type")),
                        totalBytes = cursor.getLong(cursor.getColumnIndexOrThrow("total_bytes")),
                        downloadedBytes = cursor.getLong(cursor.getColumnIndexOrThrow("downloaded_bytes")),
                        status = normalizedStatus,
                        stagingPath = cursor.getString(cursor.getColumnIndexOrThrow("staging_path")),
                        destinationUri = cursor.getString(cursor.getColumnIndexOrThrow("destination_uri")),
                        etag = cursor.getString(cursor.getColumnIndexOrThrow("etag")),
                        lastModified = cursor.getString(cursor.getColumnIndexOrThrow("last_modified")),
                        errorMessage = cursor.getString(cursor.getColumnIndexOrThrow("error_message")),
                        createdAt = cursor.getLong(cursor.getColumnIndexOrThrow("created_at")),
                        completedAt = if (cursor.isNull(cursor.getColumnIndexOrThrow("completed_at"))) {
                            null
                        } else {
                            cursor.getLong(cursor.getColumnIndexOrThrow("completed_at"))
                        }
                    )
                )
            }
        }
        return list
    }

    @Synchronized
    fun upsertDownload(job: DownloadJob) {
        val cv = ContentValues().apply {
            put("id", job.id)
            put("original_url", job.originalUrl)
            put("resolved_url", job.resolvedUrl)
            put("file_name", job.fileName)
            put("mime_type", job.mimeType)
            put("total_bytes", job.totalBytes)
            put("downloaded_bytes", job.downloadedBytes)
            put("status", job.status.name)
            put("staging_path", job.stagingPath)
            put("destination_uri", job.destinationUri)
            put("etag", job.etag)
            put("last_modified", job.lastModified)
            put("error_message", job.errorMessage)
            put("created_at", job.createdAt)
            put("completed_at", job.completedAt)
        }
        writableDatabase.insertWithOnConflict(TABLE_DOWNLOADS, null, cv, SQLiteDatabase.CONFLICT_REPLACE)
    }

    @Synchronized
    fun deleteDownload(id: String) {
        val db = writableDatabase
        db.beginTransaction()
        try {
            db.delete(TABLE_CHUNKS, "download_id = ?", arrayOf(id))
            db.delete(TABLE_DOWNLOADS, "id = ?", arrayOf(id))
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
        }
    }

    @Synchronized
    fun saveChunks(downloadId: String, chunks: List<Chunk>) {
        val db = writableDatabase
        db.beginTransaction()
        try {
            db.delete(TABLE_CHUNKS, "download_id = ?", arrayOf(downloadId))
            for (c in chunks) {
                val cv = ContentValues().apply {
                    put("download_id", downloadId)
                    put("chunk_index", c.index)
                    put("start_offset", c.startOffset)
                    put("end_offset", c.endOffset)
                    put("written_bytes", c.writtenBytes)
                    put("is_completed", if (c.isCompleted) 1 else 0)
                }
                db.insert(TABLE_CHUNKS, null, cv)
            }
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
        }
    }

    @Synchronized
    fun loadChunks(downloadId: String): List<Chunk> {
        val list = mutableListOf<Chunk>()
        readableDatabase.rawQuery(
            "SELECT * FROM $TABLE_CHUNKS WHERE download_id = ? ORDER BY chunk_index ASC",
            arrayOf(downloadId)
        ).use { cursor ->
            while (cursor.moveToNext()) {
                val idx = cursor.getInt(cursor.getColumnIndexOrThrow("chunk_index"))
                list.add(
                    Chunk(
                        id = "${downloadId}_$idx",
                        downloadId = downloadId,
                        index = idx,
                        startOffset = cursor.getLong(cursor.getColumnIndexOrThrow("start_offset")),
                        endOffset = cursor.getLong(cursor.getColumnIndexOrThrow("end_offset")),
                        writtenBytes = cursor.getLong(cursor.getColumnIndexOrThrow("written_bytes")),
                        isCompleted = cursor.getInt(cursor.getColumnIndexOrThrow("is_completed")) == 1
                    )
                )
            }
        }
        return list
    }
}
