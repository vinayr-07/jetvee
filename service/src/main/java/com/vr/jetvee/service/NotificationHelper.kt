package com.vr.jetvee.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.content.Context
import android.os.Build
import androidx.core.app.NotificationCompat

class NotificationHelper(private val context: Context) {
    companion object {
        const val CHANNEL_ID = "jetvee_download_channel"
        const val NOTIFICATION_ID = 1001
    }

    init {
        createChannel()
    }

    private fun createChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "Jetvee Active Downloads",
                NotificationManager.IMPORTANCE_LOW
            ).apply {
                description = "Shows real-time download throughput and progress"
            }
            val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            manager.createNotificationChannel(channel)
        }
    }

    fun buildDownloadNotification(
        activeCount: Int,
        speedBps: Long,
        totalBytes: Long,
        downloadedBytes: Long
    ): Notification {
        val speedMb = speedBps.toDouble() / (1024.0 * 1024.0)
        val progressPercent = if (totalBytes > 0) ((downloadedBytes * 100) / totalBytes).toInt() else 0

        return NotificationCompat.Builder(context, CHANNEL_ID)
            .setContentTitle("Jetvee Download Manager ($activeCount active)")
            .setContentText(String.format("%.2f MB/s • %d%% downloaded", speedMb, progressPercent))
            .setSmallIcon(android.R.drawable.stat_sys_download)
            .setProgress(100, progressPercent, totalBytes <= 0)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .build()
    }
}
