package com.vr.jetvee.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalClipboard
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import com.vr.jetvee.service.FilenameSanitizer
import kotlinx.coroutines.launch
import java.util.Locale

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun AddDownloadSheet(
    onDismiss: () -> Unit,
    initialConcurrency: Int = 32,
    onStartDownload: (url: String, fileName: String, totalBytes: Long, concurrencyTier: Int, mimeType: String) -> Unit
) {
    var urlText by remember { mutableStateOf("") }
    var fileNameText by remember { mutableStateOf("") }
    var selectedConcurrency by remember { mutableIntStateOf(initialConcurrency) }

    val coroutineScope = rememberCoroutineScope()
    val probeCoordinator = remember(coroutineScope) { ProbeCoordinator(coroutineScope) }
    val probeState by probeCoordinator.state.collectAsState()

    DisposableEffect(probeCoordinator) {
        onDispose { probeCoordinator.dispose() }
    }

    val clipboard = LocalClipboard.current

    val matchedMetadata = probeState.metadata?.takeIf {
        probeState.hasProbed && probeState.probedForUrl == urlText.trim()
    }
    val resolvedUrl = matchedMetadata?.takeIf { it.isSuccess }?.url
    val detectedSize = matchedMetadata?.takeIf { it.isSuccess }?.contentLength ?: 0L
    val detectedMime = matchedMetadata?.takeIf { it.isSuccess }?.mimeType ?: "application/octet-stream"
    val acceptsRanges = matchedMetadata?.takeIf { it.isSuccess }?.acceptsRanges ?: false
    val isProbing = probeState.isProbing
    val probeError = if (probeState.probedForUrl == urlText.trim()) probeState.errorMessage else null
    val hasProbed = probeState.hasProbed && probeState.probedForUrl == urlText.trim()

    LaunchedEffect(probeState.activeGeneration, probeState.hasProbed, matchedMetadata) {
        val meta = matchedMetadata ?: return@LaunchedEffect
        if (meta.isSuccess) {
            fileNameText = FilenameSanitizer.sanitizeFilename(meta.fileName)
        } else if (fileNameText.isBlank() && meta.fileName.isNotBlank()) {
            fileNameText = FilenameSanitizer.sanitizeFilename(meta.fileName)
        }
    }

    fun executeProbe(targetUrl: String) {
        probeCoordinator.startProbe(targetUrl)
    }

    ModalBottomSheet(
        onDismissRequest = onDismiss,
        sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true)
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 24.dp)
                .padding(bottom = 32.dp)
                .verticalScroll(rememberScrollState())
        ) {
            Text(
                text = "New Accelerated Download",
                style = MaterialTheme.typography.headlineSmall,
                fontWeight = FontWeight.Bold
            )
            Text(
                text = "Multi-threaded native range engine powered by Rust",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )

            Spacer(modifier = Modifier.height(20.dp))

            // URL input with Paste & Inspect buttons
            LaunchedEffect(urlText) {
                val trimmed = urlText.trim()
                val looksLikeFullUrl = (trimmed.startsWith("http://", ignoreCase = true) ||
                        trimmed.startsWith("https://", ignoreCase = true)) &&
                        trimmed.indexOf('/', startIndex = 8) != -1
                if (looksLikeFullUrl && !hasProbed && !isProbing) {
                    kotlinx.coroutines.delay(450)
                    if (urlText.trim() == trimmed && !hasProbed && !isProbing) {
                        executeProbe(trimmed)
                    }
                }
            }

            OutlinedTextField(
                value = urlText,
                onValueChange = {
                    urlText = it
                    probeCoordinator.onUrlEdited(it)
                },
                label = { Text("Download Link (Video or File URL)") },
                placeholder = { Text("https://example.com/video.mp4") },
                modifier = Modifier.fillMaxWidth(),
                singleLine = false,
                maxLines = 3,
                trailingIcon = {
                    if (urlText.isBlank()) {
                        TextButton(
                            onClick = {
                                coroutineScope.launch {
                                    val clipData = clipboard.getClipEntry()?.clipData
                                    val clip = if (clipData != null && clipData.itemCount > 0) {
                                        clipData.getItemAt(0).text?.toString()?.trim()
                                    } else null
                                    if (!clip.isNullOrBlank()) {
                                        urlText = clip
                                        probeCoordinator.onUrlEdited(clip)
                                        executeProbe(clip)
                                    }
                                }
                            }
                        ) {
                            Text("Paste")
                        }
                    } else {
                        IconButton(onClick = {
                            urlText = ""
                            probeCoordinator.onUrlEdited("")
                        }) {
                            Text("✕")
                        }
                    }
                }
            )

            Spacer(modifier = Modifier.height(12.dp))

            // Fetch details button
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                if (isProbing) {
                    Row(verticalAlignment = Alignment.CenterVertically) {
                        CircularProgressIndicator(modifier = Modifier.size(16.dp), strokeWidth = 2.dp)
                        Spacer(modifier = Modifier.width(8.dp))
                        Text("Detecting size & range support...", style = MaterialTheme.typography.bodySmall)
                    }
                } else {
                    Spacer(modifier = Modifier.width(1.dp))
                }

                Button(
                    onClick = { executeProbe(urlText) },
                    enabled = urlText.isNotBlank() && !isProbing,
                    contentPadding = PaddingValues(horizontal = 16.dp, vertical = 8.dp)
                ) {
                    Text(if (hasProbed) "Re-inspect" else "Detect Details")
                }
            }

            // Probe results card
            if (hasProbed && probeError == null) {
                Spacer(modifier = Modifier.height(16.dp))
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    colors = CardDefaults.cardColors(
                        containerColor = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.6f)
                    )
                ) {
                    Column(modifier = Modifier.padding(16.dp)) {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Text("Detected Size:", style = MaterialTheme.typography.bodyMedium, fontWeight = FontWeight.SemiBold)
                            Text(
                                text = if (detectedSize > 0) formatFileSize(detectedSize) else "Stream (Unknown size)",
                                style = MaterialTheme.typography.bodyMedium,
                                fontWeight = FontWeight.Bold,
                                color = MaterialTheme.colorScheme.primary
                            )
                        }

                        Spacer(modifier = Modifier.height(6.dp))

                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Text("Content Type:", style = MaterialTheme.typography.bodyMedium)
                            Text(detectedMime, style = MaterialTheme.typography.bodyMedium)
                        }

                        Spacer(modifier = Modifier.height(6.dp))

                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Text("Range Acceleration:", style = MaterialTheme.typography.bodyMedium)
                            Text(
                                text = if (acceptsRanges) "✓ Supported (Multi-thread)" else "Single Connection Only",
                                style = MaterialTheme.typography.bodyMedium,
                                fontWeight = FontWeight.SemiBold,
                                color = if (acceptsRanges) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.error
                            )
                        }
                    }
                }
            } else if (probeError != null) {
                Spacer(modifier = Modifier.height(12.dp))
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    colors = CardDefaults.cardColors(
                        containerColor = MaterialTheme.colorScheme.errorContainer.copy(alpha = 0.5f)
                    )
                ) {
                    Text(
                        text = "Detection note: $probeError",
                        modifier = Modifier.padding(12.dp),
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onErrorContainer
                    )
                }
            }

            Spacer(modifier = Modifier.height(16.dp))

            // File Name field
            OutlinedTextField(
                value = fileNameText,
                onValueChange = { fileNameText = it },
                label = { Text("File Name & Extension") },
                placeholder = { Text("video.mp4") },
                modifier = Modifier.fillMaxWidth(),
                singleLine = true
            )

            Spacer(modifier = Modifier.height(20.dp))

            // Concurrency / Thread Selector
            Text(
                text = "Parallel Download Connections",
                style = MaterialTheme.typography.titleSmall,
                fontWeight = FontWeight.SemiBold
            )
            Text(
                text = "Direct independent TCP sockets with dynamic tail work-stealing",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )

            Spacer(modifier = Modifier.height(8.dp))

            val concurrencyOptions = listOf(8, 16, 32, 64, 128, 256, 512)
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .horizontalScroll(rememberScrollState()),
                horizontalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                concurrencyOptions.forEach { count ->
                    FilterChip(
                        selected = selectedConcurrency == count,
                        onClick = { selectedConcurrency = count },
                        label = {
                            Text(
                                text = when (count) {
                                    32 -> "32x (Recommended)"
                                    256 -> "256x (Extreme)"
                                    512 -> "512x (Max)"
                                    else -> "${count}x"
                                }
                            )
                        }
                    )
                }
            }

            Spacer(modifier = Modifier.height(28.dp))

            // Action Buttons
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.End
            ) {
                TextButton(onClick = onDismiss) {
                    Text("Cancel")
                }
                Spacer(modifier = Modifier.width(12.dp))
                Button(
                    onClick = {
                        val finalUrl = resolvedUrl?.takeIf { it.isNotBlank() } ?: urlText.trim()
                        val finalSize = if (detectedSize > 0) detectedSize else 0L
                        val safeName = FilenameSanitizer.sanitizeFilename(fileNameText)
                        onStartDownload(
                            finalUrl,
                            safeName,
                            finalSize,
                            selectedConcurrency,
                            detectedMime
                        )
                        onDismiss()
                    },
                    enabled = urlText.isNotBlank() && fileNameText.isNotBlank() && !isProbing
                ) {
                    Text("Start Download")
                }
            }
        }
    }
}

private fun formatFileSize(bytes: Long): String {
    if (bytes <= 0) return "Unknown"
    val kb = bytes / 1024.0
    val mb = kb / 1024.0
    val gb = mb / 1024.0
    return when {
        gb >= 1.0 -> String.format(Locale.US, "%.2f GB (%d bytes)", gb, bytes)
        mb >= 1.0 -> String.format(Locale.US, "%.1f MB (%d bytes)", mb, bytes)
        kb >= 1.0 -> String.format(Locale.US, "%.1f KB", kb)
        else -> "$bytes bytes"
    }
}
