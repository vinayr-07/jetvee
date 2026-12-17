package com.vr.jetvee.ui

import com.vr.jetvee.service.UrlMetadata
import com.vr.jetvee.service.UrlProbe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicLong

data class ProbeUiState(
    val currentUrl: String = "",
    val activeGeneration: Long = 0L,
    val isProbing: Boolean = false,
    val hasProbed: Boolean = false,
    val probedForUrl: String? = null,
    val metadata: UrlMetadata? = null,
    val errorMessage: String? = null,
)

/**
 * Generation-tracked coordinator for URL metadata probing.
 * Cancels superseded requests and ignores out-of-order stale probe responses so metadata
 * from an earlier URL can never overwrite state after the user edits the URL input.
 */
class ProbeCoordinator(
    private val scope: CoroutineScope,
    private val probeFn: suspend (String) -> UrlMetadata = { UrlProbe.probe(it) },
) {
    private val generationCounter = AtomicLong(0L)
    private var activeJob: Job? = null

    private val _state = MutableStateFlow(ProbeUiState())
    val state: StateFlow<ProbeUiState> = _state.asStateFlow()

    fun onUrlEdited(newUrl: String) {
        val nextGen = generationCounter.incrementAndGet()
        activeJob?.cancel()
        activeJob = null
        _state.value = ProbeUiState(
            currentUrl = newUrl,
            activeGeneration = nextGen,
            isProbing = false,
            hasProbed = false,
            probedForUrl = null,
            metadata = null,
            errorMessage = null,
        )
    }

    fun startProbe(rawUrl: String): Long {
        val trimmed = rawUrl.trim()
        val requestGen = generationCounter.incrementAndGet()
        activeJob?.cancel()

        if (!trimmed.startsWith("http://", ignoreCase = true) &&
            !trimmed.startsWith("https://", ignoreCase = true)
        ) {
            activeJob = null
            _state.value = ProbeUiState(
                currentUrl = rawUrl,
                activeGeneration = requestGen,
                isProbing = false,
                hasProbed = false,
                probedForUrl = null,
                metadata = null,
                errorMessage = null,
            )
            return requestGen
        }

        _state.value = ProbeUiState(
            currentUrl = rawUrl,
            activeGeneration = requestGen,
            isProbing = true,
            hasProbed = false,
            probedForUrl = null,
            metadata = null,
            errorMessage = null,
        )

        activeJob = scope.launch {
            val result = try {
                probeFn(trimmed)
            } catch (ce: CancellationException) {
                throw ce
            } catch (t: Throwable) {
                UrlMetadata(
                    url = trimmed,
                    errorMessage = t.message ?: "Failed to probe host",
                )
            }

            // Reject stale completions whose generation or URL no longer match the current editor state
            val latest = _state.value
            if (latest.activeGeneration != requestGen || latest.currentUrl.trim() != trimmed) {
                return@launch
            }

            _state.value = ProbeUiState(
                currentUrl = latest.currentUrl,
                activeGeneration = requestGen,
                isProbing = false,
                hasProbed = true,
                probedForUrl = trimmed,
                metadata = result,
                errorMessage = if (result.isSuccess) null else result.errorMessage,
            )
        }
        return requestGen
    }

    fun dispose() {
        generationCounter.incrementAndGet()
        activeJob?.cancel()
        activeJob = null
    }
}
