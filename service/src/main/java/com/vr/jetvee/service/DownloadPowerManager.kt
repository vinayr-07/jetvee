package com.vr.jetvee.service

import android.content.Context
import android.net.wifi.WifiManager
import android.os.Build
import android.os.PowerManager
import android.util.Log

/**
 * Coordinates CPU PARTIAL_WAKE_LOCK and low-latency WifiLock strictly while downloads are active
 * so Android Doze / modem DTIM power-saving does not throttle 5G / Wi-Fi 6 transfers when the screen dims.
 */
class DownloadPowerManager(context: Context) {
    private val appContext = context.applicationContext
    private val powerManager = appContext.getSystemService(Context.POWER_SERVICE) as PowerManager
    private val wifiManager = appContext.getSystemService(Context.WIFI_SERVICE) as WifiManager

    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    private var activeHeld = false

    @Synchronized
    fun setDownloadsActive(active: Boolean) {
        if (active == activeHeld) return
        if (active) {
            acquire()
        } else {
            release()
        }
    }

    private fun acquire() {
        try {
            if (wakeLock == null) {
                wakeLock = powerManager.newWakeLock(
                    PowerManager.PARTIAL_WAKE_LOCK,
                    "Jetvee::DownloadWakeLock"
                ).apply { setReferenceCounted(false) }
            }
            // Safety cap timeout (2 hours) prevents orphan battery drain on abnormal process kill
            if (wakeLock?.isHeld == false) {
                wakeLock?.acquire(2 * 60 * 60 * 1000L)
            }

            if (wifiLock == null) {
                val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                } else {
                    @Suppress("DEPRECATION")
                    WifiManager.WIFI_MODE_FULL_HIGH_PERF
                }
                wifiLock = wifiManager.createWifiLock(mode, "Jetvee::DownloadWifiLock").apply {
                    setReferenceCounted(false)
                }
            }
            if (wifiLock?.isHeld == false) {
                wifiLock?.acquire()
            }
            activeHeld = true
        } catch (t: Throwable) {
            Log.w("Jetvee", "Unable to acquire download power/wifi lock: ${t.message}")
        }
    }

    @Synchronized
    fun release() {
        try {
            if (wifiLock?.isHeld == true) {
                wifiLock?.release()
            }
        } catch (_: Throwable) {}

        try {
            if (wakeLock?.isHeld == true) {
                wakeLock?.release()
            }
        } catch (_: Throwable) {}

        activeHeld = false
    }
}
