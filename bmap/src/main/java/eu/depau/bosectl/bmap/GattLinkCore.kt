package eu.depau.bosectl.bmap

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.withTimeout

/**
 * Pure-Kotlin lifecycle, framing, and write-cancellation core for [GattTransport].
 *
 * Kept Android-free so GATT callback races, early disconnects, and write
 * cancellation can be unit-tested in `:bmap:testDebugUnitTest`.
 */
internal class GattLinkCore(
    private val gattSuccess: Int = 0,
    private val writeTimeoutMs: Long = 5_000L,
    private val onUnsolicited: (BmapPacket) -> Unit = {},
    private val onPacketRx: (BmapPacket) -> Unit = {},
    private val onUnparsableMessage: (ByteArray) -> Unit = {},
    private val onClosePlatform: () -> Unit = {},
    inboxCapacity: Int = INBOX_CAPACITY,
) {
    /**
     * Connection-attempt callback state shared with the platform callback
     * before [GattLinkCore] is attached.
     */
    class SessionState {
        private val lock = Any()
        private var disconnected = false
        private var owner: GattLinkCore? = null

        fun attach(link: GattLinkCore): Boolean = synchronized(lock) {
            if (disconnected) return@synchronized false
            owner = link
            true
        }

        fun detach(link: GattLinkCore) {
            synchronized(lock) {
                if (owner === link) owner = null
            }
        }

        fun markDisconnected() {
            val target = synchronized(lock) {
                disconnected = true
                owner
            }
            target?.onDisconnected()
        }

        fun currentOwner(): GattLinkCore? = synchronized(lock) { owner }
    }

    private val stateLock = Any()
    private var closed = false
    private var platformClosed = false
    private var attachedSession: SessionState? = null

    // Bounded: a device flooding notifications fails closed instead of dropping frames.
    // One write is in flight at a time, so acks need few.
    val inbox = BoundedInbox(inboxCapacity, onOverflow = ::close)
    private val writeAcks = Channel<Int>(4, BufferOverflow.DROP_OLDEST)
    private val reassembler = BleReassembler()

    @Volatile
    var isConnected: Boolean = true
        private set

    @Volatile
    var requestPending: Boolean = false

    fun attach(session: SessionState) {
        val attached = synchronized(stateLock) {
            if (closed) return
            if (!session.attach(this)) {
                false
            } else {
                attachedSession = session
                true
            }
        }
        if (!attached) {
            close()
            throw BmapConnectionException("LE link disconnected during setup")
        }
    }

    fun onDisconnected() {
        synchronized(stateLock) {
            retireLocked()
        }
    }

    fun onFrame(frame: ByteArray) {
        val message = synchronized(stateLock) {
            if (closed) return
            reassembler.accept(frame)
        } ?: return
        val packets = parseAllPackets(message)
        if (packets.isEmpty()) {
            onUnparsableMessage(message)
            return
        }
        for (packet in packets) {
            onPacketRx(packet)
            val deliverToInbox = synchronized(stateLock) {
                if (closed) return
                requestPending
            }
            if (deliverToInbox) inbox.offer(packet)
            else onUnsolicited(packet)
        }
    }

    fun onWriteAck(status: Int) {
        synchronized(stateLock) {
            if (closed) return
            writeAcks.trySend(status)
        }
    }

    suspend fun send(
        packet: ByteArray,
        mtu: Int,
        writeFrame: (ByteArray) -> Unit,
    ) {
        if (!isConnected) throw BmapConnectionException("LE link is down")
        for (frame in segmentForBle(packet, mtu)) {
            while (writeAcks.tryReceive().isSuccess) Unit  // no stale ack may count
            try {
                writeFrame(frame)
            } catch (e: CancellationException) {
                close()
                throw e
            } catch (e: BmapException) {
                close()
                throw e
            } catch (e: Throwable) {
                close()
                throw BmapConnectionException("GATT write failed", e)
            }
            val status = try {
                withTimeout(writeTimeoutMs) { writeAcks.receive() }
            } catch (e: TimeoutCancellationException) {
                // A late ack would be taken for the next write's: the link state
                // is unknown, so retire it rather than reuse it.
                close()
                throw BmapTimeoutException("GATT write not acknowledged in ${writeTimeoutMs}ms")
            } catch (e: CancellationException) {
                close()
                throw e
            } catch (e: Exception) {
                close()
                throw BmapConnectionException("GATT write failed", e)
            }
            if (status != gattSuccess) {
                close()
                throw BmapConnectionException("GATT write status $status")
            }
        }
    }

    fun close() {
        val shouldClosePlatform = synchronized(stateLock) {
            retireLocked()
            if (platformClosed) {
                false
            } else {
                platformClosed = true
                true
            }
        }
        if (shouldClosePlatform) {
            runCatching { onClosePlatform() }
        }
    }

    private fun retireLocked() {
        closed = true
        isConnected = false
        attachedSession?.detach(this)
        attachedSession = null
        inbox.close()
        writeAcks.close()
        reassembler.reset()
    }
}
