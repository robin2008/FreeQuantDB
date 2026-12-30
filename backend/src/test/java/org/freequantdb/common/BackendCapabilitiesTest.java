package org.freequantdb.common;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BackendCapabilitiesTest {
    @Test
    void currentBackendAdvertisesEveryCapabilityAsAvailable() {
        var capabilities = BackendCapabilities.current();
        assertEquals(true, capabilities.get("easytier"));
        assertEquals(true, capabilities.get("ssh_worker"));
        assertEquals(true, capabilities.get("publication"));
        assertEquals(true, capabilities.get("upgrade"));
        assertEquals(true, capabilities.get("webtorrent"));
        assertEquals(true, capabilities.get("concat"));
        assertTrue(capabilities.values().stream().allMatch(Boolean.TRUE::equals));
    }
}
