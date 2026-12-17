package com.vr.jetvee.ui

import android.app.Application
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.vr.jetvee.data.model.DownloadJob
import com.vr.jetvee.service.AppDownloadCoordinator
import com.vr.jetvee.service.ConnectivityStatus
import com.vr.jetvee.service.NetworkState
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn

data class DashboardUiState(
    val aggregateSpeedBps: Long = 0L,
    val activeWorkerCount: Int = 0,
    val optimalWorkerCount: Int = 8,
    val configuredConcurrencyTier: Int = 32,
    val bufferPoolUsedMb: Double = 0.0,
    val bufferPoolCapacityMb: Double = 256.0,
    val activeDownloadsCount: Int = 0,
    val protocolMode: String = "HTTP/1.1 Keep-Alive",
    val hedgesTriggered: Int = 0,
    val slowReplacements: Int = 0,
    val isNetworkAvailable: Boolean = true,
    val networkState: NetworkState = NetworkState(
        status = ConnectivityStatus.ONLINE_VALIDATED,
        hasNetwork = true,
        hasInternetCapability = true,
        isValidated = true,
    ),
    val useFuseBypassStaging: Boolean = true,
    val engineVersion: String = "Initializing...",
    val downloads: List<DownloadJob> = emptyList()
)

class DashboardViewModel(application: Application) : AndroidViewModel(application) {
    private val coordinator = AppDownloadCoordinator.getInstance(application)

    val uiState: StateFlow<DashboardUiState> = combine(
        coordinator.engineState,
        coordinator.downloads
    ) { engine, downloads ->
        DashboardUiState(
            aggregateSpeedBps = engine.aggregateSpeedBps,
            activeWorkerCount = engine.activeWorkerCount,
            optimalWorkerCount = engine.optimalWorkerCount,
            configuredConcurrencyTier = engine.configuredConcurrencyTier,
            bufferPoolUsedMb = engine.bufferPoolUsedMb,
            bufferPoolCapacityMb = engine.bufferPoolCapacityMb,
            activeDownloadsCount = engine.activeDownloadsCount,
            protocolMode = engine.protocolMode,
            hedgesTriggered = engine.hedgesTriggered,
            slowReplacements = engine.slowReplacements,
            isNetworkAvailable = engine.isNetworkAvailable,
            networkState = engine.networkState,
            useFuseBypassStaging = engine.useFuseBypassStaging,
            engineVersion = engine.engineVersion,
            downloads = downloads
        )
    }.stateIn(
        scope = viewModelScope,
        started = SharingStarted.WhileSubscribed(5_000),
        initialValue = DashboardUiState()
    )

    fun setConcurrencyTier(tier: Int) = coordinator.setConcurrencyTier(tier)

    fun setFuseBypassStaging(enabled: Boolean) = coordinator.setFuseBypassStaging(enabled)

    fun addDownload(
        url: String,
        fileName: String,
        totalBytes: Long,
        concurrencyTier: Int = uiState.value.configuredConcurrencyTier,
        mimeType: String = "application/octet-stream"
    ) = coordinator.addDownload(url, fileName, totalBytes, concurrencyTier, mimeType)

    fun togglePauseResume(id: String) = coordinator.togglePauseResume(id)

    fun deleteDownload(id: String, deleteFileFromStorage: Boolean) =
        coordinator.deleteDownload(id, deleteFileFromStorage)

    fun cancelDownload(id: String) = deleteDownload(id, deleteFileFromStorage = false)
}
