package eu.depau.bosectl.debug

import java.util.concurrent.atomic.AtomicBoolean

/** Probes drive the device directly; overlapping runs would interleave writes. */
class ProbeGate {
    private val running = AtomicBoolean(false)

    fun tryAcquire(): Boolean = running.compareAndSet(false, true)

    fun release() {
        running.set(false)
    }
}
