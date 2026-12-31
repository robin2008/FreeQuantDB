package org.freequantdb.common;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Optional feature flags advertised by the resident backend.
 * Phase 0 reports every capability as available so current clients keep today's behavior.
 * A missing field continues to mean "assume the historical default".
 */
public final class BackendCapabilities {
    private BackendCapabilities() {}

    public static Map<String, Boolean> current() {
        var capabilities = new LinkedHashMap<String, Boolean>();
        capabilities.put("easytier", true);
        capabilities.put("ssh_worker", true);
        capabilities.put("publication", true);
        capabilities.put("upgrade", true);
        capabilities.put("webtorrent", true);
        capabilities.put("concat", true);
        return capabilities;
    }
}
