package com.vr.jetvee.service

import android.app.NotificationManager
import android.app.job.JobInfo
import android.app.job.JobParameters
import android.app.job.JobScheduler
import android.app.job.JobService
import android.content.ComponentName
import android.content.Context
import android.os.Build
import android.util.Log
import com.vr.jetvee.data.model.DownloadStatus
import com.vr.jetvee.engine.EngineBridge
import kotlinx.coroutines.*

/**
 * Coordinates active User-Initiated Data Transfer (UIDT) background privileges and notifications
 * across the app's downloads without coupling :service directly to :app ViewModels.
 */
object DownloadServiceCoordinator {
    const val UIDT_JOB_ID = 4041

    @Volatile
    var onSystemInterruptPause: (() -> Unit)? = null

    fun ensureUidtScheduled(context: Context, estimatedBytes: Long = 100L * 1024L * 1024L) {
        val scheduler = context.getSystemService(Context.JOB_SCHEDULER_SERVICE) as? JobScheduler ?: return
        if (scheduler.getPendingJob(UIDT_JOB_ID) != null) return

        val builder = JobInfo.Builder(
            UIDT_JOB_ID,
            ComponentName(context.applicationContext, DownloadUidtJobService::class.java)
        )
            .setRequiredNetworkType(JobInfo.NETWORK_TYPE_ANY)
            .setEstimatedNetworkBytes(estimatedBytes.coerceAtLeast(1024L * 1024L), 0L)

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            builder.setUserInitiated(true)
        }

        try {
            scheduler.schedule(builder.build())
        } catch (t: Throwable) {
            // Device/OEM may decline UIDT if app is currently backgrounded; downloads continue cleanly
            Log.w("Jetvee", "UIDT JobScheduler enqueue note: ${t.message}")
        }
    }

    fun cancelUidtJob(context: Context) {
        val scheduler = context.getSystemService(Context.JOB_SCHEDULER_SERVICE) as? JobScheduler ?: return
        try {
            scheduler.cancel(UIDT_JOB_ID)
        } catch (_: Throwable) {}
    }
}

class DownloadUidtJobService : JobService() {
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var monitorJob: Job? = null

    override fun onStartJob(params: JobParameters?): Boolean {
        // Ensure Application-scoped coordinator stays active even if Activity is closed
        AppDownloadCoordinator.getInstance(applicationContext)
        val notificationHelper = NotificationHelper(applicationContext)
        val notificationManager =
            applicationContext.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager

        val initialNotification = notificationHelper.buildDownloadNotification(
            activeCount = 1,
            speedBps = 0L,
            totalBytes = 0L,
            downloadedBytes = 0L
        )

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE && params != null) {
            setNotification(
                params,
                NotificationHelper.NOTIFICATION_ID,
                initialNotification,
                JOB_END_NOTIFICATION_POLICY_DETACH
            )
        }

        monitorJob?.cancel()
        monitorJob = serviceScope.launch {
            while (isActive) {
                try {
                    val coordinator = AppDownloadCoordinator.getInstance(applicationContext)
                    val activeJobs = coordinator.downloads.value.filter {
                        it.status == DownloadStatus.DOWNLOADING || it.status == DownloadStatus.FINALIZING
                    }
                    val snap = EngineBridge.getEngineSnapshot()
                    if (snap.activeDownloadsCount == 0u && activeJobs.none { it.status == DownloadStatus.FINALIZING }) {
                        notificationManager.cancel(NotificationHelper.NOTIFICATION_ID)
                        jobFinished(params, false)
                        break
                    }
                    val activeTotalBytes = activeJobs.sumOf { it.totalBytes.coerceAtLeast(0L) }
                    val activeDownloadedBytes = if (activeJobs.isNotEmpty()) {
                        activeJobs.sumOf { it.downloadedBytes.coerceAtLeast(0L) }
                    } else {
                        snap.totalDownloadedBytes.toLong()
                    }
                    val note = notificationHelper.buildDownloadNotification(
                        activeCount = activeJobs.size.coerceAtLeast(snap.activeDownloadsCount.toInt()),
                        speedBps = snap.aggregateSpeedBps.toLong(),
                        totalBytes = activeTotalBytes,
                        downloadedBytes = activeDownloadedBytes
                    )
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE && params != null) {
                        setNotification(
                            params,
                            NotificationHelper.NOTIFICATION_ID,
                            note,
                            JOB_END_NOTIFICATION_POLICY_DETACH
                        )
                    } else {
                        notificationManager.notify(NotificationHelper.NOTIFICATION_ID, note)
                    }
                } catch (_: Throwable) {}
                delay(1000)
            }
        }

        return true
    }

    override fun onStopJob(params: JobParameters?): Boolean {
        monitorJob?.cancel()
        DownloadServiceCoordinator.onSystemInterruptPause?.invoke()
        return true // Reschedule cleanly if OS paused the transfer job
    }

    override fun onDestroy() {
        monitorJob?.cancel()
        serviceScope.cancel()
        super.onDestroy()
    }
}
