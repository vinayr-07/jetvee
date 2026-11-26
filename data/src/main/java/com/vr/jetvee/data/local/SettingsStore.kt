package com.vr.jetvee.data.local

import android.content.Context
import androidx.datastore.core.DataStore
import androidx.datastore.preferences.core.Preferences
import androidx.datastore.preferences.core.booleanPreferencesKey
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.intPreferencesKey
import androidx.datastore.preferences.preferencesDataStore
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map

private val Context.jetveeDataStore: DataStore<Preferences> by preferencesDataStore(name = "jetvee_settings")

class SettingsStore(private val context: Context) {
    companion object {
        private val KEY_CONCURRENCY_TIER = intPreferencesKey("concurrency_tier")
        private val KEY_FUSE_BYPASS_STAGING = booleanPreferencesKey("use_fuse_bypass_staging_v2")
    }

    val concurrencyTierFlow: Flow<Int> = context.jetveeDataStore.data.map { prefs ->
        prefs[KEY_CONCURRENCY_TIER] ?: 32
    }

    val fuseBypassEnabledFlow: Flow<Boolean> = context.jetveeDataStore.data.map { prefs ->
        prefs[KEY_FUSE_BYPASS_STAGING] ?: true
    }

    suspend fun setConcurrencyTier(tier: Int) {
        context.jetveeDataStore.edit { prefs ->
            prefs[KEY_CONCURRENCY_TIER] = tier
        }
    }

    suspend fun setFuseBypassEnabled(enabled: Boolean) {
        context.jetveeDataStore.edit { prefs ->
            prefs[KEY_FUSE_BYPASS_STAGING] = enabled
        }
    }
}
