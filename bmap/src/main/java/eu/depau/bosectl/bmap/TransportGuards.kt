package eu.depau.bosectl.bmap

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.ExecutionException
import java.util.concurrent.atomic.AtomicReference

/** Upper bounds that keep a misbehaving or hostile device from exhausting memory. */
internal const val INBOX_CAPACITY = 64
internal const val MAX_DRAIN_PACKETS = 64
internal const val MAX_DRAIN_TOTAL_MS = 10_000L

/**
 * Bounded response inbox that fails closed on overflow instead of silently
 * dropping earlier frames.
 */
internal class BoundedInbox(
    private val capacity: Int = INBOX_CAPACITY,
    private val onOverflow: () -> Unit,
) {
    private val channel = Channel<BmapPacket>(capacity)

    @Volatile
    var overflowed: Boolean = false
        private set

    fun offer(packet: BmapPacket): Boolean {
        val result = channel.trySend(packet)
        if (result.isSuccess) return true
        if (!result.isClosed && !overflowed) {
            overflowed = true
            channel.close(BmapConnectionException("Response inbox overflowed ($capacity frames)"))
            onOverflow()
        }
        return false
    }

    fun drainPending() {
        while (channel.tryReceive().isSuccess) Unit
        if (overflowed) {
            throw BmapConnectionException("Response inbox overflowed ($capacity frames)")
        }
    }

    suspend fun receive(timeoutMs: Long): BmapPacket {
        if (overflowed) {
            throw BmapConnectionException("Response inbox overflowed ($capacity frames)")
        }
        return try {
            withTimeout(timeoutMs) { channel.receive() }
        } catch (e: TimeoutCancellationException) {
            throw BmapTimeoutException("No response within ${timeoutMs}ms")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (overflowed) {
                throw BmapConnectionException("Response inbox overflowed ($capacity frames)", e)
            }
            throw BmapConnectionException("Link closed while waiting for response", e)
        }
    }

    suspend fun receiveForDrain(timeoutMs: Long, first: Boolean): BmapPacket? {
        if (overflowed) {
            throw BmapConnectionException("Response inbox overflowed ($capacity frames)")
        }
        val result = withTimeoutOrNull(timeoutMs) { channel.receiveCatching() } ?: return null
        if (result.isClosed) {
            if (overflowed) {
                throw BmapConnectionException(
                    "Response inbox overflowed ($capacity frames)",
                    result.exceptionOrNull(),
                )
            }
            if (first) {
                throw BmapConnectionException(
                    "Link closed while waiting for response",
                    result.exceptionOrNull(),
                )
            }
            return null
        }
        return result.getOrNull()
    }

    fun close() {
        channel.close()
    }
}

private val MAC = Regex("^([0-9A-Fa-f]{2}:){5}([0-9A-Fa-f]{2})$")

/** Bluetooth addresses are stable identifiers; logs keep only the last octet. */
fun redactMac(mac: String?): String {
    val match = mac?.let { MAC.matchEntire(it) } ?: return "<redacted>"
    return "**:**:**:**:**:" + match.groupValues[2].uppercase()
}

/**
 * Collect the frames that answer one request: wait [firstTimeoutMs] for the
 * first, then keep reading until [silenceMs] passes without one. A device that
 * keeps talking is cut off after [maxPackets] frames or [totalMs] overall.
 *
 * [receive] returns null when nothing arrived within the given timeout.
 */
internal suspend fun drainResponses(
    firstTimeoutMs: Long,
    silenceMs: Long,
    totalMs: Long,
    maxPackets: Int,
    receive: suspend (Long) -> BmapPacket?,
): List<BmapPacket> {
    if (totalMs <= 0) throw BmapConnectionException("Response drain exceeded ${totalMs}ms")
    val deadline = System.nanoTime() + totalMs * 1_000_000
    val firstWaitMs = minOf(firstTimeoutMs, totalMs)
    val first = receive(firstWaitMs) ?: if (firstTimeoutMs > totalMs) {
        throw BmapConnectionException("Response drain exceeded ${totalMs}ms")
    } else {
        throw BmapTimeoutException("No response within ${firstTimeoutMs}ms")
    }
    val packets = mutableListOf(first)
    while (packets.size < maxPackets) {
        val remaining = (deadline - System.nanoTime()) / 1_000_000
        if (remaining <= 0) {
            throw BmapConnectionException("Response drain exceeded ${totalMs}ms")
        }
        val waitMs = minOf(silenceMs, remaining)
        val next = receive(waitMs)
        if (next == null) {
            if (waitMs < silenceMs) {
                throw BmapConnectionException("Response drain exceeded ${totalMs}ms")
            }
            return packets
        }
        packets.add(next)
    }
    throw BmapConnectionException("Response drain truncated at $maxPackets packets")
}

/**
 * Run [drainResponses] and retire the transport session if the drain is
 * incomplete or fails, so ambiguous in-flight replies cannot leak into a
 * subsequent request.
 */
internal suspend fun drainResponsesOrRetire(
    firstTimeoutMs: Long,
    silenceMs: Long,
    totalMs: Long,
    maxPackets: Int,
    retire: () -> Unit,
    receive: suspend (Long) -> BmapPacket?,
): List<BmapPacket> =
    try {
        drainResponses(
            firstTimeoutMs = firstTimeoutMs,
            silenceMs = silenceMs,
            totalMs = totalMs,
            maxPackets = maxPackets,
            receive = receive,
        )
    } catch (e: Throwable) {
        runCatching(retire)
        throw e
    }

/**
 * Run blocking Bluetooth I/O with a hard deadline. Socket connect/write do not
 * react to thread interrupts, so on timeout [close] is called to unblock them.
 */
internal fun <T> runBlockingWithCloseDeadline(
    timeoutMs: Long,
    close: () -> Unit,
    block: () -> T,
): T {
    val executor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "bmap-io-deadline").apply { isDaemon = true }
    }
    try {
        val future = executor.submit<T>(block)
        return try {
            future.get(timeoutMs, TimeUnit.MILLISECONDS)
        } catch (e: TimeoutException) {
            runCatching(close)
            future.cancel(true)
            throw BmapTimeoutException("Bluetooth I/O did not finish within ${timeoutMs}ms")
        } catch (e: ExecutionException) {
            throw e.cause ?: e
        } catch (e: InterruptedException) {
            runCatching(close)
            future.cancel(true)
            Thread.currentThread().interrupt()
            throw e
        }
    } finally {
        executor.shutdownNow()
    }
}

/**
 * Wait up to [timeoutMs] for the packet that answers [sent], forwarding any
 * intervening pushes to [onUnsolicited] without suspending on slow collectors.
 */
internal suspend fun awaitMatchingResponse(
    sent: ByteArray,
    timeoutMs: Long,
    receive: suspend (Long) -> BmapPacket,
    onUnsolicited: (BmapPacket) -> Unit,
): BmapPacket {
    if (timeoutMs <= 0) throw BmapTimeoutException("No response within ${timeoutMs}ms")
    val deadline = System.nanoTime() + timeoutMs * 1_000_000
    return try {
        withTimeout(timeoutMs) {
            while (true) {
                val remaining = (deadline - System.nanoTime()) / 1_000_000
                if (remaining <= 0) {
                    throw BmapTimeoutException("No response within ${timeoutMs}ms")
                }
                val packet = receive(remaining)
                if (answersRequest(sent, packet)) return@withTimeout packet
                onUnsolicited(packet)
            }
            @Suppress("UNREACHABLE_CODE")
            error("unreachable")
        }
    } catch (e: TimeoutCancellationException) {
        throw BmapTimeoutException("No response within ${timeoutMs}ms")
    } catch (e: BmapTimeoutException) {
        throw BmapTimeoutException("No response within ${timeoutMs}ms")
    } catch (e: CancellationException) {
        throw e
    }
}

/**
 * Run [block] on [ioDispatcher] and return its [AutoCloseable] result, closing
 * it if the caller coroutine is cancelled after [block] constructs it but before
 * `withContext` resumes on the caller's dispatcher.
 */
internal suspend fun <T : AutoCloseable> withIoHandoff(
    ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    block: suspend () -> T,
): T {
    val createdRef = AtomicReference<T?>(null)
    return try {
        withContext(ioDispatcher) {
            val created = block()
            createdRef.set(created)
            created
        }
    } catch (e: Throwable) {
        createdRef.getAndSet(null)?.let { runCatching { it.close() } }
        throw e
    }
}
