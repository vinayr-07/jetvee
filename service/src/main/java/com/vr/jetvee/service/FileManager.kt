package com.vr.jetvee.service

import android.content.ContentValues
import android.content.Context
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.os.ParcelFileDescriptor
import android.provider.MediaStore
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream

class FileManager(private val context: Context) {

    /**
     * Creates a direct app-private staging file inside `filesDir/staging/` to bypass Android
     * Scoped Storage FUSE overhead during high-frequency parallel positional `pwritev` writes.
     * Returns `(stagingPath, detachedRawFd)`.
     */
    fun createStagedDestination(downloadId: String): Pair<String, Int> {
        val stagingDir = File(context.filesDir, "staging").apply { mkdirs() }
        val stagedFile = File(stagingDir, "$downloadId.part")
        if (!stagedFile.exists()) {
            stagedFile.createNewFile()
        }
        val pfd = ParcelFileDescriptor.open(stagedFile, ParcelFileDescriptor.MODE_READ_WRITE)
        return Pair(stagedFile.absolutePath, pfd.detachFd())
    }

    /**
     * Re-opens an existing staged `.part` file without truncating so multi-chunk downloads resume
     * cleanly from persisted chunk offsets after Pause or process restart.
     */
    fun openExistingStagedFile(stagingPath: String): Int? {
        val stagedFile = File(stagingPath)
        if (!stagedFile.exists()) return null
        val pfd = ParcelFileDescriptor.open(stagedFile, ParcelFileDescriptor.MODE_READ_WRITE)
        return pfd.detachFd()
    }

    fun openExistingDestination(uriString: String): Int? = runCatching {
        val uri = Uri.parse(uriString)
        val pfd = if (uri.scheme == "content") {
            context.contentResolver.openFileDescriptor(uri, "rw")
        } else {
            val path = uri.path ?: return null
            val file = File(path)
            if (file.exists()) {
                ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_WRITE)
            } else {
                null
            }
        } ?: return null
        pfd.detachFd()
    }.getOrNull()

    /**
     * Moves / copies a completed staging `.part` file sequentially (using a 2 MiB buffer) into
     * public Android MediaStore storage and deletes the staging file upon success.
     */
    fun finalizeStagingToMediaStore(
        stagingPath: String,
        fileName: String,
        mimeType: String = "application/octet-stream"
    ): Uri {
        val stagedFile = File(stagingPath)
        if (!stagedFile.exists()) {
            throw IllegalStateException("Staged download missing: $stagingPath")
        }

        val resolvedMime = resolveMimeType(fileName, mimeType)

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            val uri = insertMediaStoreEntry(fileName, resolvedMime)
            if (uri != null) {
                try {
                    context.contentResolver.openFileDescriptor(uri, "w")?.use { pfd ->
                        FileInputStream(stagedFile).use { input ->
                            FileOutputStream(pfd.fileDescriptor).use { output ->
                                val buffer = ByteArray(2 * 1024 * 1024)
                                while (true) {
                                    val read = input.read(buffer)
                                    if (read == -1) break
                                    output.write(buffer, 0, read)
                                }
                                output.flush()
                            }
                        }
                    }
                    markDownloadComplete(uri)
                    stagedFile.delete()
                    return uri
                } catch (e: Throwable) {
                    runCatching { context.contentResolver.delete(uri, null, null) }
                    throw e
                }
            }
        }

        // Guaranteed fallback to app external downloads dir
        val baseDir = context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS) ?: context.filesDir
        val jetveeDir = File(baseDir, "Jetvee").apply { mkdirs() }
        val finalFile = File(jetveeDir, fileName)
        if (finalFile.exists()) {
            finalFile.delete()
        }
        stagedFile.copyTo(finalFile, overwrite = true)
        stagedFile.delete()
        return Uri.fromFile(finalFile)
    }

    fun createDownloadDestination(fileName: String, mimeType: String = "application/octet-stream"): Pair<Uri, Int> {
        val resolver = context.contentResolver
        val resolvedMime = resolveMimeType(fileName, mimeType)

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            val uri = insertMediaStoreEntry(fileName, resolvedMime)
            if (uri != null) {
                val pfd = resolver.openFileDescriptor(uri, "rwt")
                if (pfd != null) {
                    return Pair(uri, pfd.detachFd())
                }
            }
        }

        val baseDir = context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS) ?: context.filesDir
        val jetveeDir = File(baseDir, "Jetvee").apply { mkdirs() }
        val targetFile = File(jetveeDir, fileName)
        if (!targetFile.exists()) {
            targetFile.createNewFile()
        }
        val pfd = ParcelFileDescriptor.open(targetFile, ParcelFileDescriptor.MODE_READ_WRITE)
        return Pair(Uri.fromFile(targetFile), pfd.detachFd())
    }

    private fun resolveMimeType(fileName: String, mimeType: String): String {
        val ext = fileName.substringAfterLast('.', "").lowercase()
        return if (mimeType.isNotBlank() && mimeType != "application/octet-stream") {
            mimeType
        } else if (ext.isNotEmpty()) {
            android.webkit.MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)
                ?: "application/octet-stream"
        } else {
            "application/octet-stream"
        }
    }

    private fun insertMediaStoreEntry(fileName: String, resolvedMime: String): Uri? {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return null
        val resolver = context.contentResolver
        val (collectionUri, subDir) = if (resolvedMime.startsWith("video/")) {
            Pair(
                MediaStore.Video.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                Environment.DIRECTORY_MOVIES + "/Jetvee"
            )
        } else if (resolvedMime.startsWith("audio/")) {
            Pair(
                MediaStore.Audio.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                Environment.DIRECTORY_MUSIC + "/Jetvee"
            )
        } else {
            Pair(
                MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                Environment.DIRECTORY_DOWNLOADS + "/Jetvee"
            )
        }

        val contentValues = ContentValues().apply {
            put(MediaStore.MediaColumns.DISPLAY_NAME, fileName)
            put(MediaStore.MediaColumns.MIME_TYPE, resolvedMime)
            put(MediaStore.MediaColumns.RELATIVE_PATH, subDir)
            put(MediaStore.MediaColumns.IS_PENDING, 1)
        }

        var uri = runCatching { resolver.insert(collectionUri, contentValues) }.getOrNull()
        if (uri == null) {
            contentValues.put(MediaStore.MediaColumns.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS + "/Jetvee")
            uri = runCatching {
                resolver.insert(MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY), contentValues)
            }.getOrNull()
        }
        return uri
    }

    fun markDownloadComplete(uri: Uri) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q && uri.scheme == "content") {
            val contentValues = ContentValues().apply {
                put(MediaStore.MediaColumns.IS_PENDING, 0)
            }
            context.contentResolver.update(uri, contentValues, null, null)
        }
    }

    fun deleteFile(uriString: String?, stagingPath: String? = null): Boolean {
        var deletedAny = false
        if (!stagingPath.isNullOrBlank()) {
            try {
                val sf = File(stagingPath)
                if (sf.exists() && sf.delete()) {
                    deletedAny = true
                }
            } catch (_: Throwable) {}
        }

        if (!uriString.isNullOrBlank()) {
            try {
                val uri = Uri.parse(uriString)
                if (uri.scheme == "content") {
                    val rows = context.contentResolver.delete(uri, null, null)
                    if (rows > 0) deletedAny = true
                } else {
                    val path = uri.path ?: uriString
                    val file = File(path)
                    if (file.exists() && file.delete()) deletedAny = true
                }
            } catch (e: Throwable) {
                android.util.Log.w("Jetvee", "Failed to delete file for URI: $uriString", e)
            }
        }
        return deletedAny
    }
}
