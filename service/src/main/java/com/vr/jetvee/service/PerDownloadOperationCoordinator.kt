package com.vr.jetvee.service

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Serializes all stateful operations (pause, resume, delete, finalization, retry, recovery)
 * per download ID using reference-counted mutexes so lock map cleanup never creates split
 * mutex instances while another coroutine is awaiting or holding the same key.
 */
class PerDownloadOperationCoordinator {
    private class RefCountedLock(
        val mutex: Mutex = Mutex(),
        var refCount: Int = 0,
    )

    private val mapLock = Any()
    private val locks = HashMap<String, RefCountedLock>()

    suspend fun <T> withLock(downloadId: String, block: suspend () -> T): T {
        val entry = synchronized(mapLock) {
            val existing = locks[downloadId] ?: RefCountedLock().also { locks[downloadId] = it }
            existing.refCount++
            existing
        }
        return try {
            entry.mutex.withLock {
                block()
            }
        } finally {
            synchronized(mapLock) {
                entry.refCount--
                if (entry.refCount == 0 && locks[downloadId] === entry) {
                    locks.remove(downloadId)
                }
            }
        }
    }

    internal fun activeLockEntryCount(): Int = synchronized(mapLock) { locks.size }
}
