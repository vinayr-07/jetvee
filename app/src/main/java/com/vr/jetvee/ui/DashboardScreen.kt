package com.vr.jetvee.ui

import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.widget.Toast
import androidx.compose.foundation.ExperimentalFoundationApi
import androidx.compose.foundation.clickable
import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.data.model.DownloadStatus
import com.vr.jetvee.service.ConnectivityStatus
import com.vr.jetvee.service.NetworkState

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun DashboardScreen(
    viewModel: DashboardViewModel,
    onAddDownloadClick: () -> Unit
) {
    val state by viewModel.uiState.collectAsState()
    val context = LocalContext.current

    var selectedJobForDetails by remember { mutableStateOf<DownloadJob?>(null) }
    var selectedJobForOptions by remember { mutableStateOf<DownloadJob?>(null) }
    var jobToDelete by remember { mutableStateOf<DownloadJob?>(null) }

    val openFileAction: (DownloadJob) -> Unit = { job ->
        job.destinationUri?.let { uriStr ->
            try {
                val intent = Intent(Intent.ACTION_VIEW).apply {
                    setDataAndType(Uri.parse(uriStr), job.mimeType)
                    addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                }
                context.startActivity(Intent.createChooser(intent, "Open ${job.fileName}"))
            } catch (t: Throwable) {
                Toast.makeText(context, "No viewer app found: ${t.message}", Toast.LENGTH_SHORT).show()
            }
        }
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Jetvee Download Manager") },
                colors = TopAppBarDefaults.topAppBarColors(
                    containerColor = MaterialTheme.colorScheme.primaryContainer,
                    titleContentColor = MaterialTheme.colorScheme.onPrimaryContainer
                )
            )
        },
        floatingActionButton = {
            FloatingActionButton(
                onClick = onAddDownloadClick,
                containerColor = MaterialTheme.colorScheme.primary
            ) {
                Text("+", style = MaterialTheme.typography.headlineMedium)
            }
        }
    ) { padding ->
        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(padding)
                .padding(horizontal = 16.dp, vertical = 8.dp)
        ) {
            ConnectivityStatusBanner(networkState = state.networkState)

            TelemetryDashboardCard(
                state = state,
                onTierSelected = { viewModel.setConcurrencyTier(it) },
                onToggleFuseBypass = { viewModel.setFuseBypassStaging(!state.useFuseBypassStaging) }
            )

            Spacer(modifier = Modifier.height(16.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Text(
                    text = "Downloads (${state.downloads.size})",
                    style = MaterialTheme.typography.titleMedium,
                    color = MaterialTheme.colorScheme.onSurface
                )
                Text(
                    text = "Tap to inspect • Hold for options",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )
            }

            Spacer(modifier = Modifier.height(8.dp))

            if (state.downloads.isEmpty()) {
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .weight(1f),
                    contentAlignment = Alignment.Center
                ) {
                    Text(
                        text = "No active downloads.\nTap + to start a parallel accelerated download.",
                        style = MaterialTheme.typography.bodyLarge,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            } else {
                LazyColumn(
                    modifier = Modifier.weight(1f),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    items(state.downloads, key = { it.id }) { job ->
                        DownloadCard(
                            job = job,
                            onClick = { selectedJobForDetails = job },
                            onLongClick = { selectedJobForOptions = job },
                            onPauseResume = { viewModel.togglePauseResume(job.id) },
                            onOpenFile = { openFileAction(job) },
                            onDelete = { jobToDelete = job }
                        )
                    }
                }
            }
        }
    }

    // Detail Sheet (View Threads / Connections)
    selectedJobForDetails?.let { job ->
        val currentJob = state.downloads.find { it.id == job.id } ?: job
        DownloadDetailSheet(
            job = currentJob,
            onDismiss = { selectedJobForDetails = null }
        )
    }

    // Context Options Bottom Sheet (Touch and Hold)
    selectedJobForOptions?.let { job ->
        val currentJob = state.downloads.find { it.id == job.id } ?: job
        DownloadOptionsBottomSheet(
            job = currentJob,
            onDismiss = { selectedJobForOptions = null },
            onInspectThreads = {
                selectedJobForOptions = null
                selectedJobForDetails = currentJob
            },
            onPauseResume = {
                selectedJobForOptions = null
                viewModel.togglePauseResume(currentJob.id)
            },
            onOpenFile = {
                selectedJobForOptions = null
                openFileAction(currentJob)
            },
            onCopyLink = {
                selectedJobForOptions = null
                val clipboard = context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager
                val clip = ClipData.newPlainText("Download Link", currentJob.originalUrl)
                clipboard?.setPrimaryClip(clip)
                Toast.makeText(context, "Download link copied", Toast.LENGTH_SHORT).show()
            },
            onDelete = {
                selectedJobForOptions = null
                jobToDelete = currentJob
            }
        )
    }

    // Delete Confirmation Dialog with Storage Checkbox
    jobToDelete?.let { job ->
        DeleteConfirmationDialog(
            job = job,
            onDismiss = { jobToDelete = null },
            onConfirm = { deleteFileFromStorage ->
                viewModel.deleteDownload(job.id, deleteFileFromStorage)
                jobToDelete = null
                if (selectedJobForDetails?.id == job.id) {
                    selectedJobForDetails = null
                }
                Toast.makeText(
                    context,
                    if (deleteFileFromStorage) "Deleted download and file" else "Deleted download entry",
                    Toast.LENGTH_SHORT
                ).show()
            }
        )
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun DownloadOptionsBottomSheet(
    job: DownloadJob,
    onDismiss: () -> Unit,
    onInspectThreads: () -> Unit,
    onPauseResume: () -> Unit,
    onOpenFile: () -> Unit,
    onCopyLink: () -> Unit,
    onDelete: () -> Unit
) {
    ModalBottomSheet(
        onDismissRequest = onDismiss,
        containerColor = MaterialTheme.colorScheme.surface
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 24.dp, vertical = 12.dp)
        ) {
            Text(
                text = job.fileName,
                style = MaterialTheme.typography.titleMedium,
                fontWeight = FontWeight.Bold,
                maxLines = 1
            )
            Spacer(modifier = Modifier.height(2.dp))
            Text(
                text = "Status: ${job.status.name} • ${job.protocol} • ${job.activeWorkers} workers",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )

            Spacer(modifier = Modifier.height(16.dp))

            ListItem(
                headlineContent = { Text("Inspect Connections & Threads") },
                supportingContent = { Text("View live byte ranges, workers, and parts") },
                leadingContent = { Text("⚡", style = MaterialTheme.typography.titleMedium) },
                modifier = Modifier.clickable { onInspectThreads() }
            )

            if (job.status == DownloadStatus.COMPLETED) {
                ListItem(
                    headlineContent = { Text("Open Downloaded File") },
                    leadingContent = { Text("📂", style = MaterialTheme.typography.titleMedium) },
                    modifier = Modifier.clickable { onOpenFile() }
                )
            } else if (job.status != DownloadStatus.FINALIZING) {
                ListItem(
                    headlineContent = { Text(if (job.status == DownloadStatus.DOWNLOADING) "Pause Download" else "Resume Download") },
                    leadingContent = { Text("⏯️", style = MaterialTheme.typography.titleMedium) },
                    modifier = Modifier.clickable { onPauseResume() }
                )
            }

            ListItem(
                headlineContent = { Text("Copy Download Link") },
                supportingContent = { Text(job.originalUrl, maxLines = 1) },
                leadingContent = { Text("🔗", style = MaterialTheme.typography.titleMedium) },
                modifier = Modifier.clickable { onCopyLink() }
            )

            ListItem(
                headlineContent = { Text("Delete Download", color = MaterialTheme.colorScheme.error) },
                supportingContent = { Text("Remove from list and optional storage cleanup") },
                leadingContent = { Text("🗑️", style = MaterialTheme.typography.titleMedium) },
                modifier = Modifier.clickable { onDelete() }
            )

            Spacer(modifier = Modifier.height(24.dp))
        }
    }
}

@Composable
fun DeleteConfirmationDialog(
    job: DownloadJob,
    onDismiss: () -> Unit,
    onConfirm: (deleteFileFromStorage: Boolean) -> Unit
) {
    var deleteFileFromStorage by remember { mutableStateOf(true) }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = { Text("Delete Download") },
        text = {
            Column {
                Text("Are you sure you want to delete \"${job.fileName}\"?")
                Spacer(modifier = Modifier.height(16.dp))
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clickable { deleteFileFromStorage = !deleteFileFromStorage },
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Checkbox(
                        checked = deleteFileFromStorage,
                        onCheckedChange = { deleteFileFromStorage = it }
                    )
                    Spacer(modifier = Modifier.width(8.dp))
                    Text(
                        text = "Also delete downloaded file from storage",
                        style = MaterialTheme.typography.bodyMedium
                    )
                }
            }
        },
        confirmButton = {
            Button(
                onClick = { onConfirm(deleteFileFromStorage) },
                colors = ButtonDefaults.buttonColors(containerColor = MaterialTheme.colorScheme.error)
            ) {
                Text("Delete")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("Cancel")
            }
        }
    )
}

internal fun connectivityBannerMessage(state: NetworkState): String? {
    return when (state.status) {
        ConnectivityStatus.ONLINE_VALIDATED -> null
        ConnectivityStatus.CONNECTED_UNVALIDATED ->
            "Network connected — validating internet reachability"
        ConnectivityStatus.CAPTIVE_PORTAL ->
            "Captive portal detected — sign in to restore downloads"
        ConnectivityStatus.RESTRICTED ->
            "Network connectivity restricted — internet access blocked"
        ConnectivityStatus.OFFLINE ->
            "Offline — waiting for an active internet network"
    }
}

@Composable
fun ConnectivityStatusBanner(networkState: NetworkState) {
    val message = connectivityBannerMessage(networkState) ?: return
    val isError = networkState.status == ConnectivityStatus.OFFLINE
    val containerColor = if (isError) {
        MaterialTheme.colorScheme.errorContainer
    } else {
        MaterialTheme.colorScheme.tertiaryContainer
    }
    val contentColor = if (isError) {
        MaterialTheme.colorScheme.onErrorContainer
    } else {
        MaterialTheme.colorScheme.onTertiaryContainer
    }
    Card(
        modifier = Modifier
            .fillMaxWidth()
            .padding(bottom = 10.dp),
        colors = CardDefaults.cardColors(containerColor = containerColor)
    ) {
        Text(
            text = message,
            modifier = Modifier.padding(horizontal = 14.dp, vertical = 10.dp),
            style = MaterialTheme.typography.bodySmall,
            fontWeight = FontWeight.Medium,
            color = contentColor,
        )
    }
}

@Composable
fun TelemetryDashboardCard(
    state: DashboardUiState,
    onTierSelected: (Int) -> Unit,
    onToggleFuseBypass: () -> Unit
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surfaceVariant
        )
    ) {
        Column(modifier = Modifier.padding(16.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = "Aggregate Throughput (${state.protocolMode})",
                        style = MaterialTheme.typography.labelMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                    val speedMb = state.aggregateSpeedBps.toDouble() / (1024.0 * 1024.0)
                    Text(
                        text = String.format("%.2f MB/s", speedMb),
                        style = MaterialTheme.typography.headlineMedium,
                        color = MaterialTheme.colorScheme.primary
                    )
                    Text(
                        text = state.engineVersion,
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.outline
                    )
                }

                Column(horizontalAlignment = Alignment.End) {
                    Text(
                        text = "AIMD Workers",
                        style = MaterialTheme.typography.labelMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                    Text(
                        text = "${state.activeWorkerCount} / ${state.optimalWorkerCount} (max ${state.configuredConcurrencyTier})",
                        style = MaterialTheme.typography.titleMedium,
                        color = MaterialTheme.colorScheme.secondary
                    )
                    Text(
                        text = "Hedges: ${state.hedgesTriggered} • Swaps: ${state.slowReplacements}",
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            }

            Spacer(modifier = Modifier.height(10.dp))

            Text(
                text = "Concurrency Ceiling (Live AIMD):",
                style = MaterialTheme.typography.labelSmall
            )

            Spacer(modifier = Modifier.height(4.dp))

            val tiers = listOf(8, 16, 32, 64, 128, 256, 512)
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .horizontalScroll(rememberScrollState()),
                horizontalArrangement = Arrangement.spacedBy(6.dp)
            ) {
                tiers.forEach { tier ->
                    FilterChip(
                        selected = state.configuredConcurrencyTier == tier,
                        onClick = { onTierSelected(tier) },
                        label = { Text("$tier") }
                    )
                }
            }

            Spacer(modifier = Modifier.height(8.dp))

            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .clip(RoundedCornerShape(8.dp))
                    .clickable(onClick = onToggleFuseBypass)
                    .padding(vertical = 4.dp),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Column(modifier = Modifier.weight(1f).padding(end = 8.dp)) {
                    Text(
                        text = if (state.useFuseBypassStaging) {
                            "⚡ FUSE-Bypass Staging: ON"
                        } else {
                            "FUSE-Bypass Staging: OFF (Direct MediaStore)"
                        },
                        style = MaterialTheme.typography.labelMedium,
                        fontWeight = FontWeight.SemiBold,
                        color = if (state.useFuseBypassStaging) {
                            MaterialTheme.colorScheme.primary
                        } else {
                            MaterialTheme.colorScheme.onSurfaceVariant
                        }
                    )
                    Text(
                        text = if (state.useFuseBypassStaging) {
                            "Fast app-private write → moved to Downloads on finish"
                        } else {
                            "Writes directly to MediaStore (no temp copy, slower on high threads)"
                        },
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
                Switch(
                    checked = state.useFuseBypassStaging,
                    onCheckedChange = { onToggleFuseBypass() }
                )
            }
        }
    }
}

@OptIn(ExperimentalFoundationApi::class)
@Composable
fun DownloadCard(
    job: DownloadJob,
    onClick: () -> Unit,
    onLongClick: () -> Unit,
    onPauseResume: () -> Unit,
    onOpenFile: () -> Unit,
    onDelete: () -> Unit
) {
    Card(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(12.dp))
            .combinedClickable(
                onClick = onClick,
                onLongClick = onLongClick
            ),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        )
    ) {
        Column(modifier = Modifier.padding(16.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Text(
                    text = job.fileName,
                    style = MaterialTheme.typography.titleSmall,
                    modifier = Modifier.weight(1f)
                )
                Text(
                    text = if (job.status == DownloadStatus.FINALIZING) "SAVING TO STORAGE" else job.status.name,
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

            if (job.status == DownloadStatus.FAILED && !job.errorMessage.isNullOrBlank()) {
                Spacer(modifier = Modifier.height(4.dp))
                Text(
                    text = "Reason: ${job.errorMessage}",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.error
                )
            }

            Spacer(modifier = Modifier.height(8.dp))

            val progress = if (job.totalBytes > 0) {
                job.downloadedBytes.toFloat() / job.totalBytes.toFloat()
            } else 0f

            LinearProgressIndicator(
                progress = { progress },
                modifier = Modifier.fillMaxWidth()
            )

            Spacer(modifier = Modifier.height(8.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                val downloadedMb = job.downloadedBytes.toDouble() / (1024.0 * 1024.0)
                val totalMb = job.totalBytes.toDouble() / (1024.0 * 1024.0)
                val speedMb = job.speedBps.toDouble() / (1024.0 * 1024.0)

                Text(
                    text = String.format("%.1f / %.1f MB", downloadedMb, totalMb),
                    style = MaterialTheme.typography.bodySmall
                )
                Text(
                    text = String.format("%.2f MB/s • %s • %dW", speedMb, job.protocol, job.activeWorkers),
                    style = MaterialTheme.typography.bodySmall
                )
            }

            Spacer(modifier = Modifier.height(6.dp))

            val startStr = formatDownloadTimestamp(job.createdAt)
            val endStr = job.completedAt?.let { formatDownloadTimestamp(it) }
            val timingSummary = if (endStr != null && job.completedAt != null) {
                val tookStr = formatDownloadDuration(job.completedAt!! - job.createdAt)
                "Start: $startStr • End: $endStr • Took: $tookStr"
            } else if (job.status == DownloadStatus.DOWNLOADING || job.status == DownloadStatus.FINALIZING) {
                val elapsedStr = formatDownloadDuration(System.currentTimeMillis() - job.createdAt)
                if (job.status == DownloadStatus.FINALIZING) {
                    "Start: $startStr • Moving staged file to Downloads ($elapsedStr)"
                } else {
                    "Start: $startStr • Elapsed: $elapsedStr"
                }
            } else {
                "Start: $startStr • End: --"
            }
            Text(
                text = timingSummary,
                style = MaterialTheme.typography.labelSmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )

            Spacer(modifier = Modifier.height(8.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Text(
                    text = "Tap to view • Hold for options",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.outline
                )

                Row(verticalAlignment = Alignment.CenterVertically) {
                    TextButton(onClick = onDelete) {
                        Text("Delete", color = MaterialTheme.colorScheme.error)
                    }
                    Spacer(modifier = Modifier.width(4.dp))
                    if (job.status == DownloadStatus.COMPLETED) {
                        Button(onClick = onOpenFile) {
                            Text("Open")
                        }
                    } else if (job.status == DownloadStatus.FINALIZING) {
                        Button(onClick = {}, enabled = false) {
                            Text("Saving...")
                        }
                    } else {
                        Button(onClick = onPauseResume) {
                            Text(if (job.status == DownloadStatus.DOWNLOADING) "Pause" else "Resume")
                        }
                    }
                }
            }
        }
    }
}
