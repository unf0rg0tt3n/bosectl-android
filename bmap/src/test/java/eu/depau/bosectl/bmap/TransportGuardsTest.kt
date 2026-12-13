package eu.depau.bosectl.bmap

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test

class TransportGuardsTest {

    private val packet = BmapPacket(31, 6, Op.STATUS, byteArrayOf())

    private fun receiver(channel: Channel<BmapPacket>): suspend (Long) -> BmapPacket? =
        { timeout -> withTimeoutOrNull(timeout) { channel.receive() } }

    /** A device that never stops talking must not keep a drain open forever. */
    @Test
    fun drainStopsAtPacketLimit() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        repeat(100) { channel.trySend(packet) }
        val packets = drainResponses(
            firstTimeoutMs = 100, silenceMs = 100, totalMs = 5_000, maxPackets = 8,
            receive = receiver(channel),
        )
        assertEquals(8, packets.size)
    }

    @Test
    fun drainStopsAtTotalDeadlineDespiteSteadyTraffic() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        val producer = launch {
            while (true) {
                channel.send(packet)
                delay(10)
            }
        }
        val started = System.nanoTime()
        drainResponses(
            firstTimeoutMs = 100, silenceMs = 100, totalMs = 300, maxPackets = 10_000,
            receive = receiver(channel),
        )
        producer.cancel()
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        assertTrue("drain ran ${elapsedMs}ms", elapsedMs < 1_000)
    }

    @Test
    fun drainEndsAfterSilence() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        repeat(3) { channel.trySend(packet) }
        val packets = drainResponses(
            firstTimeoutMs = 100, silenceMs = 50, totalMs = 5_000, maxPackets = 64,
            receive = receiver(channel),
        )
        assertEquals(3, packets.size)
    }

    @Test(expected = BmapTimeoutException::class)
    fun drainWithoutAnyReplyTimesOut() = runBlocking<Unit> {
        drainResponses(
            firstTimeoutMs = 50, silenceMs = 50, totalMs = 5_000, maxPackets = 64,
            receive = receiver(Channel()),
        )
    }

    /** Blocking Bluetooth I/O ignores interrupts; only closing the socket unblocks it. */
    @Test
    fun blockingCallIsClosedAtDeadline() {
        val unblock = CountDownLatch(1)
        val closed = AtomicBoolean(false)
        try {
            runBlockingWithCloseDeadline(100, close = { closed.set(true); unblock.countDown() }) {
                unblock.await(5, TimeUnit.SECONDS)
            }
            fail("Expected deadline to fire")
        } catch (_: BmapTimeoutException) {
        }
        assertTrue(closed.get())
    }

    @Test
    fun fastCallDoesNotClose() {
        val closed = AtomicBoolean(false)
        val result = runBlockingWithCloseDeadline(1_000, close = { closed.set(true) }) { 42 }
        assertEquals(42, result)
        assertFalse(closed.get())
    }

    @Test
    fun addressKeepsOnlyLastOctet() {
        assertEquals("**:**:**:**:**:F1", redactMac("aa:bb:cc:dd:ee:f1"))
        assertEquals("<redacted>", redactMac("not-a-mac"))
        assertEquals("<redacted>", redactMac(null))
    }
}
