package com.vr.jetvee

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.viewModels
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

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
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
}
