package eu.depau.bosectl.bmap

import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Test

private class ValidationTransport(var replies: List<BmapPacket> = emptyList()) : BmapTransport {
    val sent = mutableListOf<ByteArray>()
    override val unsolicited = MutableSharedFlow<BmapPacket>()
    override val isConnected = true
    override suspend fun request(packet: ByteArray): BmapPacket {
        sent.add(packet)
        return replies.firstOrNull() ?: BmapPacket(1, 2, Op.STATUS, byteArrayOf())
    }
    override suspend fun requestDrain(packet: ByteArray): List<BmapPacket> {
        sent.add(packet)
        return replies
    }
    override fun close() = Unit
}

class ValidationTest {
    @Test
    fun renameRejectsMoreThan255Utf8BytesBeforeSending() = runBlocking {
        val transport = ValidationTransport()
        try {
            BmapConnection(transport).setName("é".repeat(128)) // 128 characters, 256 bytes
            fail("Expected an oversized UTF-8 name to be rejected")
        } catch (_: IllegalArgumentException) {
            assertTrue(transport.sent.isEmpty())
        }
    }

    @Test
    fun renameAccepts255Utf8BytesWithoutTruncation() = runBlocking {
        val transport = ValidationTransport()
        val name = "é".repeat(127) + "a"
        BmapConnection(transport).setName(name)
        val packet = transport.sent.single()
        assertEquals(255, packet[3].toInt() and 0xff)
        assertArrayEquals(name.encodeToByteArray(), packet.copyOfRange(4, packet.size))
    }

    /** The BMAP length field is one byte; a longer payload would silently wrap. */
    @Test(expected = IllegalArgumentException::class)
    fun packetRejectsPayloadLongerThanLengthByte() {
        bmapPacket(1, 2, Op.SETGET, ByteArray(256))
    }

    @Test
    fun packetAccepts255BytePayload() {
        assertEquals(255, bmapPacket(1, 2, Op.SETGET, ByteArray(255))[3].toInt() and 0xff)
    }

    /** A STATUS push for another address (e.g. a mode change) is not a write ack. */
    @Test
    fun writeModeRejectsStatusForAnotherAddress() = runBlocking {
        val transport = ValidationTransport(listOf(BmapPacket(31, 3, Op.STATUS, byteArrayOf(1))))
        try {
            BmapConnection(transport).writeMode(9, "Test", 12, 5, Spatial.OFF)
            fail("Expected an unrelated STATUS to be rejected")
        } catch (_: BmapDeviceException) {
        }
    }

    @Test
    fun writeModeAcceptsStatusForModeConfig() = runBlocking {
        val transport = ValidationTransport(listOf(BmapPacket(31, 6, Op.STATUS, ByteArray(48))))
        BmapConnection(transport).writeMode(9, "Test", 12, 5, Spatial.OFF)
    }

    /** Truncating to 31 bytes must not split a multi-byte UTF-8 character. */
    @Test
    fun modeNameTruncatesOnCharacterBoundary() {
        val encoded = encodeModeName("é".repeat(20)) // 40 bytes
        val name = encoded.takeWhile { it != 0.toByte() }.toByteArray()
        assertEquals(30, name.size)
        assertEquals("é".repeat(15), name.decodeToString(throwOnInvalidSequence = true))
    }
}
