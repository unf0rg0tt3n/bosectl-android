package eu.depau.bosectl.bmap

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.ExecutionException

/** Upper bounds that keep a misbehaving or hostile device from exhausting memory. */
internal const val INBOX_CAPACITY = 64
internal const val MAX_DRAIN_PACKETS = 64
internal const val MAX_DRAIN_TOTAL_MS = 10_000L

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
    val deadline = System.nanoTime() + totalMs * 1_000_000
    val first = receive(firstTimeoutMs)
        ?: throw BmapTimeoutException("No response within ${firstTimeoutMs}ms")
    val packets = mutableListOf(first)
    while (packets.size < maxPackets) {
        val remaining = (deadline - System.nanoTime()) / 1_000_000
        if (remaining <= 0) break
        packets.add(receive(minOf(silenceMs, remaining)) ?: break)
    }
    return packets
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
