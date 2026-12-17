package com.vr.jetvee.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import com.vr.jetvee.engine.EngineBridge
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import uniffi.jetvee_engine.ChunkSnapshot

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun DownloadDetailSheet(
    job: DownloadJob,
    onDismiss: () -> Unit
) {
    var chunks by remember { mutableStateOf<List<ChunkSnapshot>>(emptyList()) }

    LaunchedEffect(job.id, job.status) {
        while (isActive) {
            try {
                chunks = EngineBridge.getChunksSnapshot(job.id)
            } catch (_: Throwable) {}
            delay(500)
        }
    }

    ModalBottomSheet(
        onDismissRequest = onDismiss,
        sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true),
        containerColor = MaterialTheme.colorScheme.surface
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .fillMaxHeight(0.9f)
                .padding(horizontal = 20.dp, vertical = 8.dp)
        ) {
            // Header
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = job.fileName,
                        style = MaterialTheme.typography.titleLarge,
                        fontWeight = FontWeight.Bold,
                        maxLines = 1
                    )
                    Spacer(modifier = Modifier.height(2.dp))
                    Text(
                        text = (if (job.status == DownloadStatus.FINALIZING) "SAVING TO STORAGE" else job.status.name) +
                                " • ${job.protocol}" +
                                if (job.status == DownloadStatus.DOWNLOADING) {
                                    " • ${job.activeWorkers} active (${job.optimalWorkers} AIMD)"
                                } else "",
                        style = MaterialTheme.typography.labelMedium,
                        color = when (job.status) {
                            DownloadStatus.DOWNLOADING -> MaterialTheme.colorScheme.primary
                            DownloadStatus.FINALIZING -> MaterialTheme.colorScheme.secondary
                            DownloadStatus.COMPLETED -> MaterialTheme.colorScheme.tertiary
                            DownloadStatus.PAUSED -> MaterialTheme.colorScheme.outline
                            else -> MaterialTheme.colorScheme.error
                        }
                    )
                }
                IconButton(onClick = onDismiss) {
                    Text("✕", style = MaterialTheme.typography.titleMedium)
                }
            }

            Spacer(modifier = Modifier.height(16.dp))

            // Speed and ETA card
            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant)
            ) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(16.dp),
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Column {
                        Text(
                            text = "Download Speed",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        val speedMb = job.speedBps.toDouble() / (1024.0 * 1024.0)
                        Text(
                            text = String.format("%.2f MB/s", speedMb),
                            style = MaterialTheme.typography.headlineSmall,
                            fontWeight = FontWeight.Bold,
                            color = MaterialTheme.colorScheme.primary
                        )
                    }
                    Column(horizontalAlignment = Alignment.End) {
                        Text(
                            text = "Estimated Time Left",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        val etaText = if (job.etaSeconds > 0 && job.status == DownloadStatus.DOWNLOADING) {
                            val mins = job.etaSeconds / 60
                            val secs = job.etaSeconds % 60
                            if (mins > 0) "${mins}m ${secs}s" else "${secs}s"
                        } else if (job.status == DownloadStatus.FINALIZING) {
                            "Saving..."
                        } else if (job.status == DownloadStatus.COMPLETED) {
                            "Completed"
                        } else {
                            "--"
                        }
                        Text(
                            text = etaText,
                            style = MaterialTheme.typography.headlineSmall,
                            fontWeight = FontWeight.Bold,
                            color = MaterialTheme.colorScheme.secondary
                        )
                    }
                }
            }

            Spacer(modifier = Modifier.height(8.dp))

            // Start time, End time, and Duration info card
            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.65f))
            ) {
                val startText = formatDownloadTimestamp(job.createdAt)
                val endText = job.completedAt?.let { formatDownloadTimestamp(it) }
                    ?: when (job.status) {
                        DownloadStatus.DOWNLOADING -> "Active"
                        DownloadStatus.FINALIZING -> "Saving"
                        else -> "--"
                    }
                val durationText = when {
                    job.completedAt != null -> formatDownloadDuration(job.completedAt!! - job.createdAt)
                    job.status == DownloadStatus.DOWNLOADING || job.status == DownloadStatus.FINALIZING ->
                        formatDownloadDuration(System.currentTimeMillis() - job.createdAt)
                    else -> "--"
                }

                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 16.dp, vertical = 10.dp),
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Column {
                        Text(
                            text = "Start Time",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        Text(
                            text = startText,
                            style = MaterialTheme.typography.bodyMedium,
                            fontWeight = FontWeight.SemiBold,
                            fontFamily = FontFamily.Monospace
                        )
                    }
                    Column(horizontalAlignment = Alignment.CenterHorizontally) {
                        Text(
                            text = "End Time",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        Text(
                            text = endText,
                            style = MaterialTheme.typography.bodyMedium,
                            fontWeight = FontWeight.SemiBold,
                            fontFamily = FontFamily.Monospace
                        )
                    }
                    Column(horizontalAlignment = Alignment.End) {
                        Text(
                            text = "Time Taken",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        Text(
                            text = durationText,
                            style = MaterialTheme.typography.bodyMedium,
                            fontWeight = FontWeight.Bold,
                            color = MaterialTheme.colorScheme.primary
                        )
                    }
                }
            }

            Spacer(modifier = Modifier.height(12.dp))

            // Overall progress bar & byte stats
            val overallProgress = if (job.totalBytes > 0) {
                job.downloadedBytes.toFloat() / job.totalBytes.toFloat()
            } else 0f
            LinearProgressIndicator(
                progress = { overallProgress },
                modifier = Modifier
                    .fillMaxWidth()
                    .height(8.dp)
                    .clip(RoundedCornerShape(4.dp))
            )

            Spacer(modifier = Modifier.height(6.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                val downloadedMb = job.downloadedBytes.toDouble() / (1024.0 * 1024.0)
                val totalMb = job.totalBytes.toDouble() / (1024.0 * 1024.0)
                Text(
                    text = String.format("%.2f / %.2f MB (%.1f%%)", downloadedMb, totalMb, overallProgress * 100f),
                    style = MaterialTheme.typography.bodySmall
                )
                Text(
                    text = "${chunks.count { it.status == "Completed" }} / ${chunks.size.coerceAtLeast(1)} Parts Done",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )
            }

            Spacer(modifier = Modifier.height(16.dp))

            // Segmented Multi-part Bar (Reference: AB Download Manager RenderParts)
            Text(
                text = "Multi-Thread Range Distribution",
                style = MaterialTheme.typography.titleSmall,
                fontWeight = FontWeight.SemiBold
            )
            Spacer(modifier = Modifier.height(6.dp))
            SegmentedPartsBar(chunks = chunks, totalBytes = job.totalBytes)

            Spacer(modifier = Modifier.height(16.dp))

            // Connections / Threads Header
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Text(
                    text = "Active Connections & Chunks (${chunks.size})",
                    style = MaterialTheme.typography.titleSmall,
                    fontWeight = FontWeight.SemiBold
                )
                Text(
                    text = "Live telemetry",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.primary
                )
            }

            Spacer(modifier = Modifier.height(8.dp))

            if (chunks.isEmpty()) {
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .weight(1f),
                    contentAlignment = Alignment.Center
                ) {
                    Text(
                        text = "Allocating range chunks...",
                        style = MaterialTheme.typography.bodyMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            } else {
                LazyColumn(
                    modifier = Modifier.weight(1f),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    items(chunks, key = { it.index.toInt() }) { chunk ->
                        ChunkItemRow(chunk = chunk)
                    }
                }
            }
        }
    }
}

@Composable
fun SegmentedPartsBar(chunks: List<ChunkSnapshot>, totalBytes: Long) {
    Box(
        modifier = Modifier
            .fillMaxWidth()
            .height(12.dp)
            .clip(RoundedCornerShape(6.dp))
            .background(MaterialTheme.colorScheme.surfaceVariant)
    ) {
        if (chunks.isNotEmpty()) {
            Row(modifier = Modifier.fillMaxSize()) {
                for (chunk in chunks) {
                    val weight = if (totalBytes > 0 && chunk.totalBytes > 0UL) {
                        (chunk.totalBytes.toFloat() / totalBytes.toFloat()).coerceAtLeast(0.001f)
                    } else {
                        1f / chunks.size.toFloat()
                    }

                    val chunkProgress = if (chunk.totalBytes > 0UL) {
                        (chunk.writtenBytes.toFloat() / chunk.totalBytes.toFloat()).coerceIn(0f, 1f)
                    } else 0f

                    val chunkColor = when (chunk.status) {
                        "Completed" -> MaterialTheme.colorScheme.tertiary
                        "Downloading" -> MaterialTheme.colorScheme.primary
                        "Failed" -> MaterialTheme.colorScheme.error
                        else -> MaterialTheme.colorScheme.outlineVariant
                    }

                    Box(
                        modifier = Modifier
                            .fillMaxHeight()
                            .weight(weight)
                            .padding(horizontal = 0.5.dp)
                            .background(MaterialTheme.colorScheme.outlineVariant.copy(alpha = 0.2f))
                    ) {
                        Box(
                            modifier = Modifier
                                .fillMaxHeight()
                                .fillMaxWidth(chunkProgress)
                                .background(chunkColor)
                        )
                    }
                }
            }
        }
    }
}

@Composable
fun ChunkItemRow(chunk: ChunkSnapshot) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.5f))
    ) {
        Column(modifier = Modifier.padding(12.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text(
                        text = "Thread #" + (chunk.index + 1u).toString().padStart(2, '0'),
                        style = MaterialTheme.typography.titleSmall,
                        fontWeight = FontWeight.Bold,
                        fontFamily = FontFamily.Monospace
                    )
                    Spacer(modifier = Modifier.width(8.dp))
                    val badgeColor = when (chunk.status) {
                        "Completed" -> MaterialTheme.colorScheme.tertiary
                        "Downloading" -> MaterialTheme.colorScheme.primary
                        "Failed" -> MaterialTheme.colorScheme.error
                        else -> MaterialTheme.colorScheme.outline
                    }
                    Surface(
                        color = badgeColor.copy(alpha = 0.15f),
                        shape = RoundedCornerShape(4.dp)
                    ) {
                        Text(
                            text = chunk.status,
                            modifier = Modifier.padding(horizontal = 6.dp, vertical = 2.dp),
                            style = MaterialTheme.typography.labelSmall,
                            color = badgeColor,
                            fontWeight = FontWeight.SemiBold
                        )
                    }
                }

                val writtenMb = chunk.writtenBytes.toDouble() / (1024.0 * 1024.0)
                val totalChunkMb = chunk.totalBytes.toDouble() / (1024.0 * 1024.0)
                Text(
                    text = String.format("%.2f / %.2f MB", writtenMb, totalChunkMb),
                    style = MaterialTheme.typography.bodySmall,
                    fontFamily = FontFamily.Monospace
                )
            }

            Spacer(modifier = Modifier.height(6.dp))

            val chunkProgress = if (chunk.totalBytes > 0UL) {
                (chunk.writtenBytes.toFloat() / chunk.totalBytes.toFloat()).coerceIn(0f, 1f)
            } else 0f

            LinearProgressIndicator(
                progress = { chunkProgress },
                modifier = Modifier
                    .fillMaxWidth()
                    .height(4.dp)
                    .clip(RoundedCornerShape(2.dp)),
                color = when (chunk.status) {
                    "Completed" -> MaterialTheme.colorScheme.tertiary
                    "Downloading" -> MaterialTheme.colorScheme.primary
                    "Failed" -> MaterialTheme.colorScheme.error
                    else -> MaterialTheme.colorScheme.outlineVariant
                }
            )

            Spacer(modifier = Modifier.height(4.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                val workerLabel = if (chunk.workerId != UInt.MAX_VALUE) " • W#${chunk.workerId}" else ""
                Text(
                    text = "Range: ${chunk.startOffset} - ${chunk.endOffset}$workerLabel",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    fontFamily = FontFamily.Monospace
                )
                val speedText = if (chunk.speedBps > 0UL && chunk.status == "Downloading") {
                    String.format(" • %.2f MB/s", chunk.speedBps.toDouble() / (1024.0 * 1024.0))
                } else ""
                Text(
                    text = String.format("%.1f%%%s", chunkProgress * 100f, speedText),
                    style = MaterialTheme.typography.labelSmall,
                    fontWeight = FontWeight.Bold,
                    color = MaterialTheme.colorScheme.onSurface
                )
            }
        }
    }
}
