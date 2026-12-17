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
import java.nio.channels.FileChannel

sealed class FinalizationOutcome {
    data class Success(
        val destinationUriString: String,
        val verifiedSizeBytes: Long,
        val destinationUri: Uri? = null,
    ) : FinalizationOutcome()

    data class Failure(
        val reason: String,
        val recoverableStagingPreserved: Boolean,
        val cause: Throwable? = null,
    ) : FinalizationOutcome()
}

interface MediaStoreOps {
    fun isAvailable(): Boolean
    fun insertPending(fileName: String, mimeType: String): String?
    fun writeFromStaged(uriString: String, stagedFile: File): Long
    fun updatePendingCleared(uriString: String): Int
    fun queryPendingAndSize(uriString: String): MediaStoreEntryState?
    fun deleteEntry(uriString: String): Int
}

data class MediaStoreEntryState(
    val isPending: Int,
    val verifiedSizeBytes: Long,
)

internal class AndroidMediaStoreOps(private val context: Context) : MediaStoreOps {
    override fun isAvailable(): Boolean = Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q

    override fun insertPending(fileName: String, mimeType: String): String? {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return null
        val resolver = context.contentResolver
        val (collectionUri, subDir) = when {
            mimeType.startsWith("video/") -> Pair(
                MediaStore.Video.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                Environment.DIRECTORY_MOVIES + "/Jetvee",
            )
            mimeType.startsWith("audio/") -> Pair(
                MediaStore.Audio.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                Environment.DIRECTORY_MUSIC + "/Jetvee",
            )
            else -> Pair(
                MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                Environment.DIRECTORY_DOWNLOADS + "/Jetvee",
            )
        }

        val contentValues = ContentValues().apply {
            put(MediaStore.MediaColumns.DISPLAY_NAME, fileName)
            put(MediaStore.MediaColumns.MIME_TYPE, mimeType)
            put(MediaStore.MediaColumns.RELATIVE_PATH, subDir)
            put(MediaStore.MediaColumns.IS_PENDING, 1)
        }

        val inserted = resolver.insert(collectionUri, contentValues)
            ?: run {
                contentValues.put(
                    MediaStore.MediaColumns.RELATIVE_PATH,
                    Environment.DIRECTORY_DOWNLOADS + "/Jetvee",
                )
                resolver.insert(
                    MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
                    contentValues,
                )
            }
        return inserted?.toString()
    }

    override fun writeFromStaged(uriString: String, stagedFile: File): Long {
        val uri = Uri.parse(uriString)
        val pfd = openWriteDescriptor(uri)
            ?: throw IllegalStateException("Unable to open MediaStore write descriptor for $uriString")
        var copiedBytes = 0L
        val stagedLen = stagedFile.length()
        pfd.use {
            FileInputStream(stagedFile).channel.use { src ->
                FileOutputStream(it.fileDescriptor).channel.use { dst ->
                    dst.truncate(0L)
                    copiedBytes = FileManager.transferChannel(src, dst)
                    val dstSize = dst.size()
                    if (copiedBytes != stagedLen || dstSize != stagedLen) {
                        throw IllegalStateException(
                            "Incomplete MediaStore copy: staged=$stagedLen, copied=$copiedBytes, dstSize=$dstSize"
                        )
                    }
                }
            }
        }
        return copiedBytes
    }

    fun openWriteDescriptor(uri: Uri): ParcelFileDescriptor? {
        return context.contentResolver.openFileDescriptor(uri, "rwt")
            ?: context.contentResolver.openFileDescriptor(uri, "wt")
            ?: context.contentResolver.openFileDescriptor(uri, "w")
    }

    override fun updatePendingCleared(uriString: String): Int {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return 0
        val uri = Uri.parse(uriString)
        val values = ContentValues().apply {
            put(MediaStore.MediaColumns.IS_PENDING, 0)
        }
        return context.contentResolver.update(uri, values, null, null)
    }

    override fun queryPendingAndSize(uriString: String): MediaStoreEntryState? {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return null
        val uri = Uri.parse(uriString)
        val resolver = context.contentResolver
        val projection = arrayOf(
            MediaStore.MediaColumns.IS_PENDING,
            MediaStore.MediaColumns.SIZE,
        )
        var pending = -1
        var reportedSize = -1L
        val cursor = resolver.query(uri, projection, null, null, null) ?: return null
        cursor.use { c ->
            if (!c.moveToFirst()) return null
            val pendingIdx = c.getColumnIndex(MediaStore.MediaColumns.IS_PENDING)
            pending = if (pendingIdx >= 0) c.getInt(pendingIdx) else 0
            val sizeIdx = c.getColumnIndex(MediaStore.MediaColumns.SIZE)
            if (sizeIdx >= 0 && !c.isNull(sizeIdx)) {
                reportedSize = c.getLong(sizeIdx)
            }
        }
        val statSize = try {
            resolver.openFileDescriptor(uri, "r")?.use { it.statSize } ?: -1L
        } catch (_: Throwable) {
            -1L
        }
        val resolvedSize = if (statSize >= 0L) statSize else reportedSize
        return MediaStoreEntryState(isPending = pending, verifiedSizeBytes = resolvedSize)
    }

    override fun deleteEntry(uriString: String): Int {
        return runCatching { context.contentResolver.delete(Uri.parse(uriString), null, null) }
            .getOrDefault(0)
    }
}

class FileManager internal constructor(
    private val context: Context?,
    private val mediaStoreOps: MediaStoreOps,
    private val explicitStagingDir: File? = null,
    private val explicitFallbackDir: File? = null,
) {
    constructor(context: Context) : this(context, AndroidMediaStoreOps(context))

    private val stagingDir: File
        get() = (explicitStagingDir ?: File(requireNotNull(context).filesDir, "staging")).apply { mkdirs() }

    private fun fallbackDownloadsDir(): File {
        val dir = explicitFallbackDir ?: run {
            val ctx = requireNotNull(context)
            val baseDir = ctx.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS) ?: ctx.filesDir
            File(baseDir, "Jetvee")
        }
        return dir.apply { mkdirs() }
    }

    /**
     * Creates a unique app-private staging file inside `filesDir/staging/` and returns
     * `(stagingPath, ParcelFileDescriptor)` without prematurely detaching the native FD.
     */
    fun createStagedDestination(downloadId: String): Pair<String, ParcelFileDescriptor> {
        val stagedFile = FilenameSanitizer.createUniqueStagingFile(stagingDir, downloadId)
        val pfd = ParcelFileDescriptor.open(
            stagedFile,
            ParcelFileDescriptor.MODE_READ_WRITE or
                ParcelFileDescriptor.MODE_CREATE or
                ParcelFileDescriptor.MODE_TRUNCATE,
        )
        return Pair(stagedFile.absolutePath, pfd)
    }

    /**
     * Confines [stagingPath] inside app staging directory and opens without truncating
     * so interrupted downloads resume cleanly from committed chunk offsets.
     */
    fun openExistingStagedFile(stagingPath: String): ParcelFileDescriptor? {
        val stagedFile = File(stagingPath)
        FilenameSanitizer.assertConfinedInDirectory(stagingDir, stagedFile)
        if (!stagedFile.exists() || !stagedFile.isFile) return null
        return ParcelFileDescriptor.open(stagedFile, ParcelFileDescriptor.MODE_READ_WRITE)
    }

    fun openExistingDestination(uriString: String): ParcelFileDescriptor? = runCatching {
        val uri = Uri.parse(uriString)
        val ctx = context ?: return null
        if (uri.scheme == "content") {
            ctx.contentResolver.openFileDescriptor(uri, "rw")
        } else {
            val path = uri.path ?: return null
            val file = File(path)
            if (file.exists() && file.isFile) {
                ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_WRITE)
            } else {
                null
            }
        }
    }.getOrNull()

    /**
     * Verifies staged integrity and moves/copies completed staging bytes into public storage
     * (MediaStore on Q+ or app-private downloads fallback). Deletes staging ONLY after
     * destination completeness and verification succeed; preserves staging on all failures.
     */
    fun finalizeStagingToMediaStore(
        stagingPath: String,
        fileName: String,
        mimeType: String = "application/octet-stream",
        expectedTotalBytes: Long = -1L,
        collisionPolicy: CollisionPolicy = CollisionPolicy.UNIQUE_SUFFIX,
    ): FinalizationOutcome {
        val stagedFile = File(stagingPath)
        try {
            FilenameSanitizer.assertConfinedInDirectory(stagingDir, stagedFile)
        } catch (t: Throwable) {
            return FinalizationOutcome.Failure(
                reason = "Invalid staging path: ${t.message}",
                recoverableStagingPreserved = false,
                cause = t,
            )
        }

        if (!stagedFile.exists() || !stagedFile.isFile) {
            return FinalizationOutcome.Failure(
                reason = "Staged download file missing: $stagingPath",
                recoverableStagingPreserved = false,
            )
        }

        val actualStagedSize = stagedFile.length()
        if (expectedTotalBytes > 0L && actualStagedSize != expectedTotalBytes) {
            return FinalizationOutcome.Failure(
                reason = "Staged size mismatch before finalization: expected=$expectedTotalBytes, actual=$actualStagedSize",
                recoverableStagingPreserved = true,
            )
        }

        val safeName = FilenameSanitizer.sanitizeFilename(fileName)
        val resolvedMime = resolveMimeType(safeName, mimeType)

        if (mediaStoreOps.isAvailable()) {
            val uriString = try {
                mediaStoreOps.insertPending(safeName, resolvedMime)
            } catch (t: Throwable) {
                return FinalizationOutcome.Failure(
                    reason = "MediaStore insert failed for '$safeName': ${t.message}",
                    recoverableStagingPreserved = true,
                    cause = t,
                )
            } ?: return FinalizationOutcome.Failure(
                reason = "MediaStore insert returned null URI for '$safeName'",
                recoverableStagingPreserved = true,
            )

            try {
                val copiedBytes = mediaStoreOps.writeFromStaged(uriString, stagedFile)
                if (copiedBytes != actualStagedSize) {
                    mediaStoreOps.deleteEntry(uriString)
                    return FinalizationOutcome.Failure(
                        reason = "Incomplete MediaStore copy: staged=$actualStagedSize, copied=$copiedBytes",
                        recoverableStagingPreserved = true,
                    )
                }

                val verifyOutcome = verifyAndClearPendingMediaStore(uriString, actualStagedSize)
                return when (verifyOutcome) {
                    is FinalizationOutcome.Success -> {
                        if (!stagedFile.delete()) {
                            android.util.Log.w("Jetvee", "Finalized OK but failed to remove staging file: $stagingPath")
                        }
                        verifyOutcome
                    }
                    is FinalizationOutcome.Failure -> {
                        mediaStoreOps.deleteEntry(uriString)
                        verifyOutcome.copy(recoverableStagingPreserved = true)
                    }
                }
            } catch (t: Throwable) {
                mediaStoreOps.deleteEntry(uriString)
                return FinalizationOutcome.Failure(
                    reason = "MediaStore transfer failed: ${t.message}",
                    recoverableStagingPreserved = true,
                    cause = t,
                )
            }
        }

        // Direct filesystem destination fallback (SDK < Q or test directory mode)
        val jetveeDir = fallbackDownloadsDir()
        val finalFile = try {
            FilenameSanitizer.resolveSafeDestinationFile(
                targetDir = jetveeDir,
                rawFileName = safeName,
                collisionPolicy = collisionPolicy,
                createAtomically = collisionPolicy != CollisionPolicy.OVERWRITE,
            )
        } catch (t: Throwable) {
            return FinalizationOutcome.Failure(
                reason = "Unable to resolve safe destination file: ${t.message}",
                recoverableStagingPreserved = true,
                cause = t,
            )
        }

        return try {
            FilenameSanitizer.assertConfinedInDirectory(jetveeDir, finalFile)
            val copied = transferFile(stagedFile, finalFile)
            val finalSize = finalFile.length()
            if (copied != actualStagedSize || finalSize != actualStagedSize ||
                (expectedTotalBytes > 0L && finalSize != expectedTotalBytes)
            ) {
                runCatching { finalFile.delete() }
                return FinalizationOutcome.Failure(
                    reason = "Destination file verification failed: expected=$actualStagedSize, copied=$copied, actual=$finalSize",
                    recoverableStagingPreserved = true,
                )
            }
            if (!stagedFile.delete()) {
                android.util.Log.w("Jetvee", "Finalized OK but failed to delete staging file: $stagingPath")
            }
            val parsedUri = runCatching { Uri.fromFile(finalFile) }.getOrNull()
            FinalizationOutcome.Success(
                destinationUriString = parsedUri?.toString() ?: finalFile.toURI().toString(),
                verifiedSizeBytes = finalSize,
                destinationUri = parsedUri,
            )
        } catch (t: Throwable) {
            runCatching { finalFile.delete() }
            FinalizationOutcome.Failure(
                reason = "Destination copy failed: ${t.message}",
                recoverableStagingPreserved = true,
                cause = t,
            )
        }
    }

    internal fun verifyAndClearPendingMediaStore(
        uriString: String,
        expectedSizeBytes: Long,
    ): FinalizationOutcome {
        val rowsUpdated = try {
            mediaStoreOps.updatePendingCleared(uriString)
        } catch (t: Throwable) {
            return FinalizationOutcome.Failure(
                reason = "MediaStore update failed for $uriString: ${t.message}",
                recoverableStagingPreserved = true,
                cause = t,
            )
        }
        if (rowsUpdated <= 0) {
            return FinalizationOutcome.Failure(
                reason = "MediaStore update modified $rowsUpdated rows for $uriString",
                recoverableStagingPreserved = true,
            )
        }

        val entryState = try {
            mediaStoreOps.queryPendingAndSize(uriString)
        } catch (t: Throwable) {
            return FinalizationOutcome.Failure(
                reason = "MediaStore verification query failed for $uriString: ${t.message}",
                recoverableStagingPreserved = true,
                cause = t,
            )
        } ?: return FinalizationOutcome.Failure(
            reason = "MediaStore entry missing after clearing pending flag: $uriString",
            recoverableStagingPreserved = true,
        )

        if (entryState.isPending != 0) {
            return FinalizationOutcome.Failure(
                reason = "MediaStore entry remained IS_PENDING=${entryState.isPending} after update: $uriString",
                recoverableStagingPreserved = true,
            )
        }

        if (expectedSizeBytes >= 0L && entryState.verifiedSizeBytes != expectedSizeBytes) {
            return FinalizationOutcome.Failure(
                reason = "MediaStore size verification mismatch for $uriString: expected=$expectedSizeBytes, actual=${entryState.verifiedSizeBytes}",
                recoverableStagingPreserved = true,
            )
        }

        val parsedUri = runCatching { Uri.parse(uriString) }.getOrNull()
        return FinalizationOutcome.Success(
            destinationUriString = uriString,
            verifiedSizeBytes = entryState.verifiedSizeBytes.coerceAtLeast(0L),
            destinationUri = parsedUri,
        )
    }

    /**
     * Opens a new collision-safe, truncated destination FD directly (never retaining stale trailing bytes).
     */
    fun createDownloadDestination(
        fileName: String,
        mimeType: String = "application/octet-stream",
        collisionPolicy: CollisionPolicy = CollisionPolicy.UNIQUE_SUFFIX,
    ): Pair<Uri, ParcelFileDescriptor> {
        val safeName = FilenameSanitizer.sanitizeFilename(fileName)
        val resolvedMime = resolveMimeType(safeName, mimeType)

        if (mediaStoreOps.isAvailable()) {
            val uriStr = mediaStoreOps.insertPending(safeName, resolvedMime)
            if (uriStr != null) {
                val uri = Uri.parse(uriStr)
                val ops = mediaStoreOps
                val pfd = if (ops is AndroidMediaStoreOps) ops.openWriteDescriptor(uri) else null
                if (pfd != null) {
                    return Pair(uri, pfd)
                }
                mediaStoreOps.deleteEntry(uriStr)
            }
        }

        val jetveeDir = fallbackDownloadsDir()
        val targetFile = FilenameSanitizer.resolveSafeDestinationFile(
            targetDir = jetveeDir,
            rawFileName = safeName,
            collisionPolicy = collisionPolicy,
            createAtomically = collisionPolicy != CollisionPolicy.OVERWRITE,
        )
        FilenameSanitizer.assertConfinedInDirectory(jetveeDir, targetFile)
        val pfd = ParcelFileDescriptor.open(
            targetFile,
            ParcelFileDescriptor.MODE_READ_WRITE or
                ParcelFileDescriptor.MODE_CREATE or
                ParcelFileDescriptor.MODE_TRUNCATE,
        )
        return Pair(Uri.fromFile(targetFile), pfd)
    }

    internal fun resolveMimeType(fileName: String, mimeType: String): String {
        val ext = fileName.substringAfterLast('.', "").lowercase()
        return if (mimeType.isNotBlank() && mimeType != "application/octet-stream") {
            mimeType
        } else if (ext.isNotEmpty()) {
            runCatching {
                android.webkit.MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)
            }.getOrNull() ?: "application/octet-stream"
        } else {
            "application/octet-stream"
        }
    }

    fun markDownloadComplete(uri: Uri, expectedSizeBytes: Long = -1L): FinalizationOutcome {
        val uriString = uri.toString()
        if (mediaStoreOps.isAvailable() && uri.scheme == "content") {
            return verifyAndClearPendingMediaStore(uriString, expectedSizeBytes)
        }
        val path = uri.path
            ?: return FinalizationOutcome.Failure("Invalid file URI: $uri", recoverableStagingPreserved = true)
        val file = File(path)
        if (!file.exists() || !file.isFile) {
            return FinalizationOutcome.Failure("Destination file missing: $path", recoverableStagingPreserved = true)
        }
        val len = file.length()
        if (expectedSizeBytes > 0L && len != expectedSizeBytes) {
            return FinalizationOutcome.Failure(
                reason = "Destination file size mismatch: expected=$expectedSizeBytes, actual=$len",
                recoverableStagingPreserved = true,
            )
        }
        return FinalizationOutcome.Success(uriString, len, destinationUri = uri)
    }

    fun deleteFile(uriString: String?, stagingPath: String? = null): Boolean {
        var deletedAny = false
        if (!stagingPath.isNullOrBlank()) {
            try {
                val sf = File(stagingPath)
                FilenameSanitizer.assertConfinedInDirectory(stagingDir, sf)
                if (sf.exists() && sf.delete()) {
                    deletedAny = true
                }
            } catch (_: Throwable) {}
        }

        if (!uriString.isNullOrBlank()) {
            try {
                val uri = Uri.parse(uriString)
                val ctx = context
                if (uri.scheme == "content" && ctx != null) {
                    val rows = ctx.contentResolver.delete(uri, null, null)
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

    companion object {
        internal fun transferFile(srcFile: File, dstFile: File): Long {
            return FileInputStream(srcFile).channel.use { src ->
                FileOutputStream(dstFile, false).channel.use { dst ->
                    dst.truncate(0L)
                    transferChannel(src, dst)
                }
            }
        }

        internal fun transferChannel(src: FileChannel, dst: FileChannel): Long {
            val totalSize = src.size()
            var position = 0L
            while (position < totalSize) {
                val transferred = src.transferTo(position, totalSize - position, dst)
                if (transferred <= 0L) {
                    val remaining = (totalSize - position).coerceAtMost(2L * 1024L * 1024L).toInt()
                    val buf = java.nio.ByteBuffer.allocateDirect(remaining)
                    val read = src.read(buf, position)
                    if (read <= 0) break
                    buf.flip()
                    while (buf.hasRemaining()) {
                        dst.write(buf)
                    }
                    position += read
                } else {
                    position += transferred
                }
            }
            dst.force(true)
            return position
        }
    }
}
