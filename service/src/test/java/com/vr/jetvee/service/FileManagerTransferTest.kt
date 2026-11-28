package com.vr.jetvee.service

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

class FileManagerTransferTest {
    @Rule
    @JvmField
    val tempFolder = TemporaryFolder()

    @Test
    fun transferFileCopiesMultiMegabytePayloadExactly() {
        val src = tempFolder.newFile("staged.part")
        val dst = File(tempFolder.root, "final.bin")

        val payload = ByteArray(3 * 1024 * 1024 + 137) { idx ->
            ((idx * 31 + 7) % 256).toByte()
        }
        src.writeBytes(payload)

        FileManager.transferFile(src, dst)

        assertEquals(payload.size.toLong(), dst.length())
        assertArrayEquals(payload, dst.readBytes())
    }

    @Test
    fun transferFileHandlesEmptyFile() {
        val src = tempFolder.newFile("empty.part")
        val dst = File(tempFolder.root, "empty.bin")

        FileManager.transferFile(src, dst)

        assertEquals(0L, dst.length())
    }
}
