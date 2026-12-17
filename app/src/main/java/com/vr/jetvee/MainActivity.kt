package com.vr.jetvee

import android.Manifest
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.activity.viewModels
import androidx.core.content.ContextCompat
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import com.vr.jetvee.ui.AddDownloadSheet
import com.vr.jetvee.ui.DashboardScreen
import com.vr.jetvee.ui.DashboardViewModel
import com.vr.jetvee.ui.theme.JetveeTheme

class MainActivity : ComponentActivity() {
    private val dashboardViewModel: DashboardViewModel by viewModels()
    private val notificationPermissionLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        requestNotificationPermissionIfNeeded()
        enableEdgeToEdge()
        setContent {
            JetveeTheme {
                var showAddSheet by remember { mutableStateOf(false) }

                DashboardScreen(
                    viewModel = dashboardViewModel,
                    onAddDownloadClick = { showAddSheet = true }
                )

                if (showAddSheet) {
                    val currentTier = dashboardViewModel.uiState.value.configuredConcurrencyTier
                    AddDownloadSheet(
                        onDismiss = { showAddSheet = false },
                        initialConcurrency = currentTier,
                        onStartDownload = { url, fileName, totalBytes, concurrencyTier, mimeType ->
                            dashboardViewModel.addDownload(url, fileName, totalBytes, concurrencyTier, mimeType)
                        }
                    )
                }
            }
        }
    }

    private fun requestNotificationPermissionIfNeeded() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val granted = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.POST_NOTIFICATIONS
            ) == PackageManager.PERMISSION_GRANTED
            if (!granted) {
                notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }
    }
}
