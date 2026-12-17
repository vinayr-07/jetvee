package com.vr.jetvee.service

import java.io.File
import java.text.Normalizer
import java.util.UUID

enum class CollisionPolicy {
    UNIQUE_SUFFIX,
    FAIL_IF_EXISTS,
    OVERWRITE,
}

object FilenameSanitizer {
    private const val MAX_UTF8_BYTES = 180
    private const val MAX_EXTENSION_UTF8_BYTES = 20

    private val DOS_RESERVED_NAMES = setOf(
        "CON", "PRN", "AUX", "NUL",
        "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    )

    private val INVALID_FS_CHARS = setOf('<', '>', ':', '"', '/', '\\', '|', '?', '*')

    private fun isUnsafeControlOrBidi(cp: Int): Boolean {
        if (cp < 0x20 || cp == 0x7F || cp in 0x80..0x9F) return true
        // Explicit BiDi overrides & isolate formatting characters + zero-width markers
        if (cp == 0x200E || cp == 0x200F || cp in 0x202A..0x202E || cp in 0x2066..0x2069) {
            return true
        }
        val type = Character.getType(cp)
        return type == Character.CONTROL.toInt() ||
            type == Character.FORMAT.toInt() ||
            type == Character.SURROGATE.toInt() ||
            type == Character.PRIVATE_USE.toInt() ||
            type == Character.UNASSIGNED.toInt()
    }

    /**
     * Centralized filename sanitization handling path traversal, separators, invalid/control/BiDi
     * characters, dot/dot-dot components, DOS reserved names, Unicode normalization, and UTF-8 byte limits.
     */
    fun sanitizeFilename(rawName: String?, fallback: String = "download"): String {
        val raw = rawName.orEmpty().trim()
        if (raw.isEmpty()) return sanitizeSimpleFallback(fallback)

        // Neutralize percent-encoded directory separators or null bytes before extracting basename
        val decodedSeparators = raw
            .replace("%2f", "/", ignoreCase = true)
            .replace("%5c", "\\", ignoreCase = true)
            .replace("%00", "")

        // Compatibility compatibility-normalize first so fullwidth slashes/dots collapse cleanly, then NFC
        val nfkc = Normalizer.normalize(decodedSeparators, Normalizer.Form.NFKC)
        val normalized = Normalizer.normalize(nfkc, Normalizer.Form.NFC)

        val cleanedBuilder = StringBuilder(normalized.length)
        var i = 0
        while (i < normalized.length) {
            val cp = normalized.codePointAt(i)
            val charCount = Character.charCount(cp)
            if (!isUnsafeControlOrBidi(cp)) {
                cleanedBuilder.appendCodePoint(cp)
            }
            i += charCount
        }

        // Split on both POSIX and Windows separators and take the final non-traversal basename segment
        val segments = cleanedBuilder
            .toString()
            .split('/', '\\')
            .map { it.trim() }
            .filter { seg ->
                seg.isNotEmpty() && seg != "." && seg != ".." && !seg.all { ch -> ch == '.' }
            }

        val rawBase = segments.lastOrNull() ?: return sanitizeSimpleFallback(fallback)

        // Sanitize invalid filesystem characters and collapse embedded traversal sequences
        val fsSafe = buildString(rawBase.length) {
            for (ch in rawBase) {
                if (ch in INVALID_FS_CHARS || ch.isISOControl()) {
                    append('_')
                } else {
                    append(ch)
                }
            }
        }
            .replace("..", "_")
            .trim { it <= ' ' || it == '.' }

        if (fsSafe.isEmpty() || fsSafe == "." || fsSafe == "..") {
            return sanitizeSimpleFallback(fallback)
        }

        val (stemRaw, extRaw) = splitStemAndExtension(fsSafe)
        val safeStem = sanitizeDosReservedStem(stemRaw.ifEmpty { "download" })
        val clamped = clampUtf8Length(safeStem, extRaw, MAX_UTF8_BYTES)
        return clamped.ifBlank { sanitizeSimpleFallback(fallback) }
    }

    fun sanitizeDownloadId(downloadId: String): String {
        val cleaned = downloadId.map { ch ->
            if (ch.isLetterOrDigit() || ch == '-' || ch == '_') ch else '_'
        }.joinToString("").take(64).trim('_')
        return cleaned.ifEmpty { UUID.randomUUID().toString() }
    }

    fun createUniqueStagingFile(stagingDir: File, downloadId: String): File {
        if (!stagingDir.exists()) {
            stagingDir.mkdirs()
        }
        val safeId = sanitizeDownloadId(downloadId)
        repeat(16) {
            val candidate = File(stagingDir, "${safeId}_${UUID.randomUUID()}.part")
            assertConfinedInDirectory(stagingDir, candidate)
            if (candidate.createNewFile()) {
                return candidate
            }
        }
        throw IllegalStateException("Unable to allocate unique staging file in $stagingDir")
    }

    fun assertConfinedInDirectory(directory: File, target: File) {
        val canonicalDir = directory.canonicalFile
        val canonicalTarget = target.canonicalFile
        val dirPath = canonicalDir.path
        val prefix = if (dirPath.endsWith(File.separator)) dirPath else dirPath + File.separator
        if (!canonicalTarget.path.startsWith(prefix) || canonicalTarget.parentFile != canonicalDir) {
            throw SecurityException(
                "Destination path escapes intended directory: ${canonicalTarget.path} (expected under $dirPath)"
            )
        }
    }

    fun resolveSafeDestinationFile(
        targetDir: File,
        rawFileName: String,
        collisionPolicy: CollisionPolicy = CollisionPolicy.UNIQUE_SUFFIX,
        createAtomically: Boolean = true,
    ): File {
        if (!targetDir.exists()) {
            targetDir.mkdirs()
        }
        val sanitized = sanitizeFilename(rawFileName)
        val initial = File(targetDir, sanitized)
        assertConfinedInDirectory(targetDir, initial)

        return when (collisionPolicy) {
            CollisionPolicy.OVERWRITE -> {
                if (createAtomically && !initial.exists()) {
                    initial.createNewFile()
                }
                initial
            }
            CollisionPolicy.FAIL_IF_EXISTS -> {
                val acquired = if (createAtomically) initial.createNewFile() else !initial.exists()
                if (!acquired) {
                    throw IllegalStateException("Destination file already exists: ${initial.name}")
                }
                initial
            }
            CollisionPolicy.UNIQUE_SUFFIX -> {
                val firstAcquired = if (createAtomically) initial.createNewFile() else !initial.exists()
                if (firstAcquired) {
                    return initial
                }
                val (stem, ext) = splitStemAndExtension(sanitized)
                for (attempt in 1..10_000) {
                    val suffix = " ($attempt)"
                    val candidateName = clampUtf8Length(stem, ext, MAX_UTF8_BYTES - suffix.toByteArray(Charsets.UTF_8).size)
                        .let { name ->
                            val (cStem, cExt) = splitStemAndExtension(name)
                            if (cExt.isEmpty()) "$cStem$suffix" else "$cStem$suffix.$cExt"
                        }
                    val candidate = File(targetDir, candidateName)
                    assertConfinedInDirectory(targetDir, candidate)
                    val ok = if (createAtomically) candidate.createNewFile() else !candidate.exists()
                    if (ok) {
                        return candidate
                    }
                }
                val uuidSuffix = "_${UUID.randomUUID()}"
                val fallbackCandidate = File(targetDir, clampUtf8Length(stem + uuidSuffix, ext, MAX_UTF8_BYTES))
                assertConfinedInDirectory(targetDir, fallbackCandidate)
                if (createAtomically && !fallbackCandidate.createNewFile()) {
                    throw IllegalStateException("Failed to allocate unique destination file in $targetDir")
                }
                fallbackCandidate
            }
        }
    }

    private fun sanitizeSimpleFallback(fallback: String): String {
        val cleaned = fallback.filter { ch ->
            !ch.isISOControl() && ch !in INVALID_FS_CHARS && ch != '.'
        }.trim()
        return cleaned.ifEmpty { "download" }
    }

    private fun sanitizeDosReservedStem(stem: String): String {
        val baseBeforeDot = stem.substringBefore('.').uppercase()
        return if (baseBeforeDot in DOS_RESERVED_NAMES) "_$stem" else stem
    }

    internal fun splitStemAndExtension(name: String): Pair<String, String> {
        val lastDot = name.lastIndexOf('.')
        if (lastDot <= 0 || lastDot >= name.length - 1) {
            return Pair(name, "")
        }
        val ext = name.substring(lastDot + 1)
        val extBytes = ext.toByteArray(Charsets.UTF_8).size
        return if (extBytes in 1..MAX_EXTENSION_UTF8_BYTES && ext.all { !it.isWhitespace() }) {
            Pair(name.substring(0, lastDot), ext)
        } else {
            Pair(name, "")
        }
    }

    internal fun clampUtf8Length(stem: String, ext: String, maxBytes: Int): String {
        val extPart = if (ext.isEmpty()) "" else ".$ext"
        val extBytes = extPart.toByteArray(Charsets.UTF_8).size
        val allowedStemBytes = (maxBytes - extBytes).coerceAtLeast(1)

        val out = StringBuilder()
        var used = 0
        var i = 0
        while (i < stem.length) {
            val cp = stem.codePointAt(i)
            val count = Character.charCount(cp)
            val chStr = stem.substring(i, i + count)
            val b = chStr.toByteArray(Charsets.UTF_8).size
            if (used + b > allowedStemBytes) break
            out.append(chStr)
            used += b
            i += count
        }
        val finalStem = out.toString().trim { it <= ' ' || it == '.' }.ifEmpty { "dl" }
        return if (extPart.isEmpty()) finalStem else "$finalStem$extPart"
    }
}
