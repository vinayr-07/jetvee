package com.vr.jetvee.service

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

enum class ConnectivityStatus {
    ONLINE_VALIDATED,
    CONNECTED_UNVALIDATED,
    CAPTIVE_PORTAL,
    RESTRICTED,
    OFFLINE,
}

data class NetworkState(
    val status: ConnectivityStatus = ConnectivityStatus.OFFLINE,
    val hasNetwork: Boolean = false,
    val hasInternetCapability: Boolean = false,
    val isValidated: Boolean = false,
    val isCaptivePortal: Boolean = false,
    val isRestricted: Boolean = false,
) {
    val isNetworkAvailable: Boolean
        get() = status == ConnectivityStatus.ONLINE_VALIDATED ||
            status == ConnectivityStatus.CONNECTED_UNVALIDATED

    companion object {
        fun offline(): NetworkState = NetworkState(
            status = ConnectivityStatus.OFFLINE,
            hasNetwork = false,
            hasInternetCapability = false,
            isValidated = false,
            isCaptivePortal = false,
            isRestricted = false,
        )

        fun evaluateCapabilities(
            hasNetwork: Boolean,
            hasInternetCapability: Boolean,
            isValidated: Boolean,
            isCaptivePortal: Boolean,
            isRestricted: Boolean,
        ): NetworkState {
            if (!hasNetwork) return offline()

            val status = when {
                isCaptivePortal -> ConnectivityStatus.CAPTIVE_PORTAL
                isRestricted -> ConnectivityStatus.RESTRICTED
                !hasInternetCapability -> ConnectivityStatus.OFFLINE
                isValidated -> ConnectivityStatus.ONLINE_VALIDATED
                else -> ConnectivityStatus.CONNECTED_UNVALIDATED
            }
            return NetworkState(
                status = status,
                hasNetwork = true,
                hasInternetCapability = hasInternetCapability,
                isValidated = isValidated,
                isCaptivePortal = isCaptivePortal,
                isRestricted = isRestricted,
            )
        }
    }
}

class ConnectivityObserver(
    context: Context,
    private val onDnsInvalidated: () -> Unit,
) {
    private val connectivityManager =
        context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager

    @Volatile
    private var activeDefaultNetwork: Network? = null

    private val _networkState = MutableStateFlow(NetworkState.offline())
    val networkState: StateFlow<NetworkState> = _networkState.asStateFlow()

    private val _isNetworkAvailable = MutableStateFlow(false)
    val isNetworkAvailable: StateFlow<Boolean> = _isNetworkAvailable.asStateFlow()

    private val defaultNetworkCallback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            activeDefaultNetwork = network
            val caps = runCatching { connectivityManager.getNetworkCapabilities(network) }.getOrNull()
            publishState(fromPlatformCapabilities(caps, hasNetwork = true))
            onDnsInvalidated()
        }

        override fun onCapabilitiesChanged(network: Network, networkCapabilities: NetworkCapabilities) {
            val currentDefault = activeDefaultNetwork
            if (currentDefault == null || currentDefault == network) {
                activeDefaultNetwork = network
                publishState(fromPlatformCapabilities(networkCapabilities, hasNetwork = true))
            }
        }

        override fun onLost(network: Network) {
            val currentActive = runCatching { connectivityManager.activeNetwork }.getOrNull()
            val fallbackState = if (currentActive != null && currentActive != network) {
                activeDefaultNetwork = currentActive
                val activeCaps = runCatching {
                    connectivityManager.getNetworkCapabilities(currentActive)
                }.getOrNull()
                fromPlatformCapabilities(activeCaps, hasNetwork = activeCaps != null)
            } else null

            val resolved = resolveOnNetworkLost(
                lostNetworkKey = network.toString(),
                trackedDefaultKey = activeDefaultNetwork?.toString(),
                currentActiveNetworkKey = currentActive?.toString(),
                currentActiveNetworkState = fallbackState,
            )
            if (resolved.status == ConnectivityStatus.OFFLINE) {
                activeDefaultNetwork = null
            }
            publishState(resolved)
        }

        override fun onUnavailable() {
            activeDefaultNetwork = null
            publishState(NetworkState.offline())
        }

        override fun onLinkPropertiesChanged(network: Network, linkProperties: android.net.LinkProperties) {
            if (activeDefaultNetwork == null || activeDefaultNetwork == network) {
                onDnsInvalidated()
            }
        }
    }

    private fun publishState(state: NetworkState) {
        _networkState.value = state
        _isNetworkAvailable.value = state.isNetworkAvailable
    }

    fun start() {
        val current = runCatching { connectivityManager.activeNetwork }.getOrNull()
        activeDefaultNetwork = current
        val caps = current?.let { runCatching { connectivityManager.getNetworkCapabilities(it) }.getOrNull() }
        publishState(fromPlatformCapabilities(caps, hasNetwork = current != null))
        connectivityManager.registerDefaultNetworkCallback(defaultNetworkCallback)
    }

    fun stop() {
        try {
            connectivityManager.unregisterNetworkCallback(defaultNetworkCallback)
        } catch (_: Exception) {
        }
    }

    companion object {
        fun fromPlatformCapabilities(caps: NetworkCapabilities?, hasNetwork: Boolean = caps != null): NetworkState {
            if (!hasNetwork || caps == null) return NetworkState.offline()
            val hasInternet = caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
            val isValidated = caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED)
            val isCaptive = caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_CAPTIVE_PORTAL)
            val isNotRestricted = caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_RESTRICTED)
            return NetworkState.evaluateCapabilities(
                hasNetwork = true,
                hasInternetCapability = hasInternet,
                isValidated = isValidated,
                isCaptivePortal = isCaptive,
                isRestricted = !isNotRestricted,
            )
        }

        /**
         * Determines connectivity after a callback `onLost` signal: losing a stale or secondary
         * network must NOT declare the device offline while another active default network remains.
         */
        fun resolveOnNetworkLost(
            lostNetworkKey: String,
            trackedDefaultKey: String?,
            currentActiveNetworkKey: String?,
            currentActiveNetworkState: NetworkState?,
        ): NetworkState {
            if (currentActiveNetworkKey != null &&
                currentActiveNetworkKey != lostNetworkKey &&
                currentActiveNetworkState != null
            ) {
                return currentActiveNetworkState
            }
            if (trackedDefaultKey != null &&
                trackedDefaultKey != lostNetworkKey &&
                currentActiveNetworkState != null
            ) {
                return currentActiveNetworkState
            }
            return NetworkState.offline()
        }
    }
}
