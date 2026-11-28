package com.vr.jetvee.service

import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Test

class UrlProbeTest {
    @Test
    fun rejectsNonHttpSchemesWithoutNetworkCall() = runBlocking {
        val ftpResult = UrlProbe.probe("ftp://example.com/file.bin")
        assertFalse(ftpResult.isSuccess)
        assertNotNull(ftpResult.errorMessage)
        assertEquals("ftp://example.com/file.bin", ftpResult.url)

        val emptyResult = UrlProbe.probe("   ")
        assertFalse(emptyResult.isSuccess)
        assertNotNull(emptyResult.errorMessage)
        assertEquals("", emptyResult.url)
    }
}
