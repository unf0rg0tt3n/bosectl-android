package eu.depau.bosectl.debug

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class ProbeGateTest {

    @Test
    fun onlyOneProbeRunsAtATime() {
        val gate = ProbeGate()
        assertTrue(gate.tryAcquire())
        assertFalse(gate.tryAcquire())
        gate.release()
        assertTrue(gate.tryAcquire())
    }
}
