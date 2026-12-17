package com.vr.jetvee.engine

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.Closeable

class EngineBridgeHardeningTest {

    @Test
    fun accessingEngineBeforeInitializeThrowsRatherThanEagerInit() {
        assertFalse(EngineBridge.isInitialized())
        var thrown: IllegalStateException? = null
        try {
            EngineBridge.engine
        } catch (e: IllegalStateException) {
            thrown = e
        }
        assertTrue("Expected IllegalStateException when uninitialized", thrown != null)
    }

    @Test
    fun memoryBudgetScalesConservativelyWithDeviceCharacteristics() {
        val lowRamBudget = EngineBridge.calculateNativeMemoryBudgetMb(
            totalDeviceRamMb = 1536L,
            availDeviceRamMb = 400L,
            appHeapMaxMb = 128L,
            isLowRamDevice = true,
            concurrencyTier = 512,
        )
        assertTrue("Low-RAM budget should stay <= 64 MB, was $lowRamBudget", lowRamBudget in 32..64)

        val midRangeBudget = EngineBridge.calculateNativeMemoryBudgetMb(
            totalDeviceRamMb = 4096L,
            availDeviceRamMb = 1200L,
            appHeapMaxMb = 256L,
            isLowRamDevice = false,
            concurrencyTier = 256,
        )
        assertTrue(
            "Mid-range 4GB budget should stay conservative <= 240 MB, was $midRangeBudget",
            midRangeBudget in 32..240,
        )

        val flagshipBudget = EngineBridge.calculateNativeMemoryBudgetMb(
            totalDeviceRamMb = 12288L,
            availDeviceRamMb = 4096L,
            appHeapMaxMb = 512L,
            isLowRamDevice = false,
            concurrencyTier = 512,
        )
        assertTrue("Flagship budget bounded <= 256 MB, was $flagshipBudget", flagshipBudget in 32..256)
    }

    @Test
    fun managedFdTransferClosesOnPreTransferFailureAndPreventsDoubleCloseAfterTransfer() {
        var closeCount = 0
        val fakeFd = Closeable { closeCount++ }
        val failingDetach = ManagedFdTransfer(fakeFd) { throw IllegalStateException("detach failed") }
        try {
            failingDetach.transferToNative { 99 }
        } catch (_: IllegalStateException) {
        }
        assertEquals(1, closeCount)
        assertEquals(FdOwnershipState.CLOSED_ON_PRE_TRANSFER_FAILURE, failingDetach.state)

        var negativeCloseCount = 0
        val negativeFd = Closeable { negativeCloseCount++ }
        val negativeTransfer = ManagedFdTransfer(negativeFd) { -1 }
        try {
            negativeTransfer.transferToNative { 99 }
        } catch (_: IllegalStateException) {
        }
        assertEquals(1, negativeCloseCount)
        assertEquals(FdOwnershipState.CLOSED_ON_PRE_TRANSFER_FAILURE, negativeTransfer.state)

        var transferredCloseCount = 0
        val validFd = Closeable { transferredCloseCount++ }
        val postTransferFailure = ManagedFdTransfer(validFd) { 77 }
        var passedFd = -1
        try {
            postTransferFailure.transferToNative { fd ->
                passedFd = fd
                throw RuntimeException("Rust returned error after taking ownership")
            }
        } catch (_: RuntimeException) {
        }
        assertEquals(77, passedFd)
        assertEquals(FdOwnershipState.TRANSFERRED_TO_NATIVE, postTransferFailure.state)
        assertEquals(0, transferredCloseCount)
    }
}
