package eu.depau.bosectl.bmap

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.Runnable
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
    fun drainRejectsPacketLimitInsteadOfReturningPartialReplies() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        repeat(100) { channel.trySend(packet) }
        try {
            drainResponses(
                firstTimeoutMs = 100, silenceMs = 100, totalMs = 5_000, maxPackets = 8,
                receive = receiver(channel),
            )
            fail("Expected incomplete drain to fail at packet limit")
        } catch (_: BmapConnectionException) {
        }
    }

    @Test
    fun drainRejectsTotalDeadlineDespiteSteadyTraffic() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        val producer = launch {
            while (true) {
                channel.send(packet)
                delay(10)
            }
        }
        val started = System.nanoTime()
        try {
            drainResponses(
                firstTimeoutMs = 100, silenceMs = 100, totalMs = 300, maxPackets = 10_000,
                receive = receiver(channel),
            )
            fail("Expected incomplete drain to fail at total deadline")
        } catch (e: BmapConnectionException) {
            assertTrue(e.message?.contains("300ms") == true)
        } finally {
            producer.cancel()
        }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        assertTrue("drain ran ${elapsedMs}ms", elapsedMs < 1_000)
    }

    @Test
    fun drainDoesNotTreatDeadlineExhaustionAsSilence() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        channel.trySend(packet)
        try {
            drainResponses(
                firstTimeoutMs = 100, silenceMs = 200, totalMs = 150, maxPackets = 64,
                receive = receiver(channel),
            )
            fail("Expected deadline exhaustion before silenceMs to fail")
        } catch (_: BmapConnectionException) {
        }
    }

    @Test
    fun drainClampsFirstWaitToTotalBudget() = runBlocking {
        val started = System.nanoTime()
        try {
            drainResponses(
                firstTimeoutMs = 5_000, silenceMs = 100, totalMs = 120, maxPackets = 64,
                receive = receiver(Channel()),
            )
            fail("Expected first wait to be clamped to total budget")
        } catch (_: BmapConnectionException) {
        }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        assertTrue("drain ran ${elapsedMs}ms", elapsedMs < 1_000)
    }

    @Test
    fun drainRetiresSessionOnPacketLimit() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        repeat(10) { channel.trySend(packet) }
        val retired = AtomicBoolean(false)
        try {
            drainResponsesOrRetire(
                firstTimeoutMs = 100, silenceMs = 100, totalMs = 5_000, maxPackets = 4,
                retire = { retired.set(true) },
                receive = receiver(channel),
            )
            fail("Expected packet limit failure")
        } catch (_: BmapConnectionException) {
        }
        assertTrue(retired.get())
    }

    @Test
    fun drainRetiresSessionOnTotalDeadline() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        channel.trySend(packet)
        val retired = AtomicBoolean(false)
        try {
            drainResponsesOrRetire(
                firstTimeoutMs = 100, silenceMs = 200, totalMs = 120, maxPackets = 64,
                retire = { retired.set(true) },
                receive = receiver(channel),
            )
            fail("Expected total deadline failure")
        } catch (_: BmapConnectionException) {
        }
        assertTrue(retired.get())
    }

    @Test
    fun drainRetiresSessionOnNoReply() = runBlocking {
        val retired = AtomicBoolean(false)
        try {
            drainResponsesOrRetire(
                firstTimeoutMs = 50, silenceMs = 50, totalMs = 5_000, maxPackets = 64,
                retire = { retired.set(true) },
                receive = receiver(Channel()),
            )
            fail("Expected no-reply timeout")
        } catch (_: BmapTimeoutException) {
        }
        assertTrue(retired.get())
    }

    @Test
    fun drainDoesNotRetireSessionOnSilence() = runBlocking {
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        repeat(2) { channel.trySend(packet) }
        val retired = AtomicBoolean(false)
        val packets = drainResponsesOrRetire(
            firstTimeoutMs = 100, silenceMs = 50, totalMs = 5_000, maxPackets = 64,
            retire = { retired.set(true) },
            receive = receiver(channel),
        )
        assertEquals(2, packets.size)
        assertFalse(retired.get())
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

    @Test
    fun boundedInboxAcceptsUpToCapacityWithoutOverflow() = runBlocking {
        val overflowed = AtomicBoolean(false)
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = { overflowed.set(true) })
        repeat(INBOX_CAPACITY) {
            assertTrue(inbox.offer(packet))
        }
        assertFalse(overflowed.get())
        repeat(INBOX_CAPACITY) {
            assertEquals(packet, inbox.receive(100))
        }
    }

    @Test
    fun boundedInboxOverflowAtCapacityPlusOneFailsReceiveAndInvokesCallback() = runBlocking {
        val overflowed = AtomicBoolean(false)
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = { overflowed.set(true) })
        repeat(INBOX_CAPACITY) {
            assertTrue(inbox.offer(packet))
        }
        assertFalse(inbox.offer(packet))
        assertTrue(overflowed.get())
        try {
            inbox.receive(100)
            fail("Expected BmapConnectionException on overflow")
        } catch (_: BmapConnectionException) {
        }
    }

    @Test
    fun boundedInboxOverflowFailsReceiveForDrainEvenWhenFirstIsFalse() = runBlocking {
        val overflowed = AtomicBoolean(false)
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = { overflowed.set(true) })
        repeat(INBOX_CAPACITY) {
            assertTrue(inbox.offer(packet))
        }
        assertFalse(inbox.offer(packet))
        assertTrue(overflowed.get())
        try {
            inbox.receiveForDrain(100, first = true)
            fail("Expected BmapConnectionException on overflow with first=true")
        } catch (_: BmapConnectionException) {
        }
        try {
            inbox.receiveForDrain(100, first = false)
            fail("Expected BmapConnectionException on overflow with first=false")
        } catch (_: BmapConnectionException) {
        }
    }

    @Test
    fun boundedInboxOverflowFailsDrainPending() {
        val overflowed = AtomicBoolean(false)
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = { overflowed.set(true) })
        repeat(INBOX_CAPACITY) {
            assertTrue(inbox.offer(packet))
        }
        assertFalse(inbox.offer(packet))
        try {
            inbox.drainPending()
            fail("Expected BmapConnectionException on drainPending after overflow")
        } catch (_: BmapConnectionException) {
        }
    }

    @Test
    fun boundedInboxNormalCloseAfterFirstReplyReturnsNullInReceiveForDrain() = runBlocking {
        val overflowed = AtomicBoolean(false)
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = { overflowed.set(true) })
        assertTrue(inbox.offer(packet))
        inbox.close()
        assertFalse(overflowed.get())
        assertEquals(packet, inbox.receiveForDrain(100, first = true))
        assertEquals(null, inbox.receiveForDrain(100, first = false))
    }

    @Test
    fun boundedInboxNormalCloseBeforeFirstReplyThrows() = runBlocking {
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = {})
        inbox.close()
        try {
            inbox.receiveForDrain(100, first = true)
            fail("Expected BmapConnectionException on closed inbox before first reply")
        } catch (_: BmapConnectionException) {
        }
        try {
            inbox.receive(100)
            fail("Expected BmapConnectionException on closed inbox")
        } catch (_: BmapConnectionException) {
        }
    }

    @Test(expected = BmapTimeoutException::class)
    fun boundedInboxReceiveTimesOutWhenEmpty() = runBlocking<Unit> {
        val inbox = BoundedInbox(INBOX_CAPACITY, onOverflow = {})
        inbox.receive(50)
    }

    @Test
    fun awaitMatchingResponseTimesOutDespiteContinuousPushes() = runBlocking {
        val sent = byteArrayOf(31, 6, Op.GET.toByte(), 0)
        val push = BmapPacket(2, 2, Op.STATUS, byteArrayOf())
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        val producer = launch {
            while (true) {
                channel.send(push)
                delay(5)
            }
        }
        val unsolicited = mutableListOf<BmapPacket>()
        val started = System.nanoTime()
        try {
            awaitMatchingResponse(
                sent = sent,
                timeoutMs = 150,
                receive = { timeout ->
                    withTimeoutOrNull(timeout) { channel.receive() }
                        ?: throw BmapTimeoutException("No response within ${timeout}ms")
                },
                onUnsolicited = { unsolicited.add(it) },
            )
            fail("Expected BmapTimeoutException when only push packets arrive")
        } catch (e: BmapTimeoutException) {
            assertTrue(e.message?.contains("150ms") == true)
        } finally {
            producer.cancel()
        }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        assertTrue("awaitMatchingResponse ran ${elapsedMs}ms", elapsedMs < 1_000)
        assertTrue(unsolicited.isNotEmpty())
    }

    @Test
    fun awaitMatchingResponseReturnsReplyAndForwardsPrecedingPushes() = runBlocking {
        val sent = byteArrayOf(31, 6, Op.GET.toByte(), 0)
        val push1 = BmapPacket(2, 2, Op.STATUS, byteArrayOf(1))
        val push2 = BmapPacket(4, 4, Op.STATUS, byteArrayOf(2))
        val reply = BmapPacket(31, 6, Op.STATUS, byteArrayOf(3))
        val channel = Channel<BmapPacket>(Channel.UNLIMITED)
        channel.trySend(push1)
        channel.trySend(push2)
        channel.trySend(reply)
        val unsolicited = mutableListOf<BmapPacket>()

        val result = awaitMatchingResponse(
            sent = sent,
            timeoutMs = 500,
            receive = { timeout ->
                withTimeoutOrNull(timeout) { channel.receive() }
                    ?: throw BmapTimeoutException("No response within ${timeout}ms")
            },
            onUnsolicited = { unsolicited.add(it) },
        )

        assertEquals(reply, result)
        assertEquals(listOf(push1, push2), unsolicited)
    }

    @Test
    fun runBlockingWithCloseDeadlineClosesAndPreservesInterruptFlag() {
        val started = CountDownLatch(1)
        val unblock = CountDownLatch(1)
        val closed = AtomicBoolean(false)
        val wasInterrupted = AtomicBoolean(false)
        val caughtInterrupt = AtomicBoolean(false)
        val caller = Thread.currentThread()
        val interrupter = Thread {
            started.await(2, TimeUnit.SECONDS)
            Thread.sleep(30)
            caller.interrupt()
        }
        interrupter.start()
        try {
            runBlockingWithCloseDeadline(
                timeoutMs = 5_000,
                close = {
                    closed.set(true)
                    unblock.countDown()
                },
            ) {
                started.countDown()
                unblock.await(5, TimeUnit.SECONDS)
            }
            fail("Expected InterruptedException")
        } catch (_: InterruptedException) {
            caughtInterrupt.set(true)
            wasInterrupted.set(Thread.currentThread().isInterrupted)
        } finally {
            Thread.interrupted() // clear interrupt flag so test runner isn't affected
            interrupter.join(2_000)
        }
        assertTrue(caughtInterrupt.get())
        assertTrue(wasInterrupted.get())
        assertTrue(closed.get())
    }

    @Test
    fun runBlockingWithCloseDeadlineThrowsTimeoutEvenWhenCloseThrows() {
        val unblock = CountDownLatch(1)
        val closeCalled = AtomicBoolean(false)
        try {
            runBlockingWithCloseDeadline(
                timeoutMs = 50,
                close = {
                    closeCalled.set(true)
                    unblock.countDown()
                    throw RuntimeException("close failed")
                },
            ) {
                unblock.await(5, TimeUnit.SECONDS)
            }
            fail("Expected BmapTimeoutException")
        } catch (_: BmapTimeoutException) {
        }
        assertTrue(closeCalled.get())
    }

    @Test
    fun withIoHandoffClosesResourceWhenCancelledDuringResume() = runBlocking {
        val closed = AtomicBoolean(false)
        val resource = AutoCloseable { closed.set(true) }
        val blockFinished = AtomicBoolean(false)
        val executor = Executors.newSingleThreadExecutor()
        val jobRef = AtomicReference<Job?>(null)
        val callerDispatcher = object : CoroutineDispatcher() {
            override fun dispatch(context: CoroutineContext, block: Runnable) {
                if (blockFinished.get()) {
                    jobRef.get()?.cancel()
                }
                executor.execute(block)
            }
        }
        try {
            var caught: Throwable? = null
            val job = launch(callerDispatcher, start = CoroutineStart.LAZY) {
                try {
                    withIoHandoff(Dispatchers.Default) {
                        delay(50)
                        resource.also { blockFinished.set(true) }
                    }
                } catch (t: Throwable) {
                    caught = t
                }
            }
            jobRef.set(job)
            job.start()
            job.join()
            assertTrue(caught is CancellationException)
            assertTrue(closed.get())
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun withIoHandoffReturnsResourceWithoutClosingWhenNotCancelled() = runBlocking {
        val closed = AtomicBoolean(false)
        val resource = AutoCloseable { closed.set(true) }
        val result = withIoHandoff(Dispatchers.Default) { resource }
        assertEquals(resource, result)
        assertFalse(closed.get())
    }
}
