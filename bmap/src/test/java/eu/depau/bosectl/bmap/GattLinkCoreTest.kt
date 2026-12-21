package eu.depau.bosectl.bmap

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class GattLinkCoreTest {

    private val sampleRequest = byteArrayOf(31, 6, Op.GET.toByte(), 0)
    private val sampleReply = byteArrayOf(31, 6, Op.STATUS.toByte(), 0)

    @Test
    fun writeAckCancellationRetiresTransportAndRethrowsCancellation() = runBlocking {
        val platformClosed = AtomicInteger(0)
        val writeStarted = CountDownLatch(1)
        val core = GattLinkCore(
            writeTimeoutMs = 5_000,
            onClosePlatform = { platformClosed.incrementAndGet() },
        )

        val job = launch(start = CoroutineStart.UNDISPATCHED) {
            core.send(sampleRequest, mtu = 23) {
                writeStarted.countDown()
            }
        }
        assertTrue(writeStarted.await(1, TimeUnit.SECONDS))
        job.cancel()
        job.join()

        assertTrue(job.isCancelled)
        assertFalse(core.isConnected)
        assertEquals(1, platformClosed.get())
    }

    @Test
    fun writeFrameRejectionRetiresTransportAndRethrows() = runBlocking {
        val platformClosed = AtomicInteger(0)
        val core = GattLinkCore(
            writeTimeoutMs = 5_000,
            onClosePlatform = { platformClosed.incrementAndGet() },
        )

        try {
            core.send(sampleRequest, mtu = 23) {
                throw BmapConnectionException("GATT write rejected by the stack")
            }
            fail("Expected BmapConnectionException")
        } catch (_: BmapConnectionException) {
        }

        assertFalse(core.isConnected)
        assertEquals(1, platformClosed.get())
    }

    @Test
    fun unexpectedWriteExceptionRetiresTransportAsBmapConnectionException() = runBlocking {
        val platformClosed = AtomicInteger(0)
        val core = GattLinkCore(
            writeTimeoutMs = 5_000,
            onClosePlatform = { platformClosed.incrementAndGet() },
        )

        try {
            core.send(sampleRequest, mtu = 23) {
                throw IllegalStateException("dead binder")
            }
            fail("Expected BmapConnectionException")
        } catch (e: BmapConnectionException) {
            assertTrue(e.cause is IllegalStateException)
        }

        assertFalse(core.isConnected)
        assertEquals(1, platformClosed.get())
    }

    @Test
    fun earlyDisconnectBeforeAttachThrowsAndRetiresTransport() {
        val session = GattLinkCore.SessionState()
        session.markDisconnected()

        val platformClosed = AtomicInteger(0)
        val core = GattLinkCore(
            onClosePlatform = { platformClosed.incrementAndGet() },
        )

        try {
            core.attach(session)
            fail("Expected BmapConnectionException on early disconnect")
        } catch (_: BmapConnectionException) {
        }

        assertFalse(core.isConnected)
        assertEquals(1, platformClosed.get())
    }

    @Test
    fun disconnectAfterAttachRetiresTransport() {
        val session = GattLinkCore.SessionState()
        val platformClosed = AtomicInteger(0)
        val core = GattLinkCore(
            onClosePlatform = { platformClosed.incrementAndGet() },
        )

        core.attach(session)
        assertTrue(core.isConnected)

        session.markDisconnected()
        assertFalse(core.isConnected)

        // Calling close() after onDisconnected() must still release the platform GATT handle once.
        core.close()
        assertEquals(1, platformClosed.get())
    }

    @Test
    fun concurrentOnFrameAndCloseNeverThrowsOrPublishesAfterClose() {
        val unsolicited = AtomicInteger(0)
        val executor = Executors.newFixedThreadPool(2)
        try {
            repeat(50) {
                val core = GattLinkCore(
                    onUnsolicited = { unsolicited.incrementAndGet() },
                )
                core.requestPending = true
                val startLatch = CountDownLatch(1)
                val segments = segmentForBle(sampleReply + ByteArray(30), mtu = 23)
                assertTrue(segments.size > 1)

                val frameFuture = executor.submit<Throwable?> {
                    startLatch.await()
                    try {
                        for (seg in segments) {
                            core.onFrame(seg)
                        }
                        null
                    } catch (t: Throwable) {
                        t
                    }
                }
                val closeFuture = executor.submit<Throwable?> {
                    startLatch.await()
                    try {
                        core.close()
                        null
                    } catch (t: Throwable) {
                        t
                    }
                }

                startLatch.countDown()
                assertEquals(null, frameFuture.get(2, TimeUnit.SECONDS))
                assertEquals(null, closeFuture.get(2, TimeUnit.SECONDS))
                assertFalse(core.isConnected)

                // Frames arriving after close() must be ignored.
                val before = unsolicited.get()
                core.requestPending = false
                for (seg in segments) {
                    core.onFrame(seg)
                }
                assertEquals(before, unsolicited.get())
            }
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun writeAckAfterCloseIsIgnored() = runBlocking {
        val core = GattLinkCore()
        core.close()
        // Should not throw or reopen anything
        core.onWriteAck(0)
        assertFalse(core.isConnected)
    }
}
