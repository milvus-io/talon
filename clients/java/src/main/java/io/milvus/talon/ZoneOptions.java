package io.milvus.talon;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.function.Function;
import java.util.function.Supplier;

/** Explicit per-client AZ overrides. */
public record ZoneOptions(String zone, boolean affinity) {
    public ZoneOptions {
        if (zone != null && !validZone(zone)) {
            throw new IllegalArgumentException("zone must contain 1..=256 bytes");
        }
    }

    /** Read settings once; if TALON_ZONE is unset, query the Kubernetes Node zone.
     * Requires TALON_NODE_NAME and a mounted ServiceAccount with get nodes RBAC.
     * The HTTP request has a five-second timeout; lookup failure leaves
     * the zone unknown and preserves the requested affinity policy. */
    public static ZoneOptions fromEnvironment() {
        return fromEnvironment(System::getenv);
    }

    static ZoneOptions fromEnvironment(Function<String, String> get) {
        return fromEnvironment(get, () -> KubernetesZone.resolve(get));
    }

    static ZoneOptions fromEnvironment(Function<String, String> get, Supplier<String> discover) {
        String zone = environmentZone(get);
        Boolean affinity = booleanValue(get.apply("TALON_ZONE_AFFINITY"));
        return new ZoneOptions(zone == null ? discover.get() : zone, Boolean.TRUE.equals(affinity));
    }

    private static String environmentZone(Function<String, String> get) {
        String zone = get.apply("TALON_ZONE");
        return zone == null || zone.isBlank() ? null : zone;
    }

    private static boolean validZone(String zone) {
        return !zone.isBlank() && zone.getBytes(StandardCharsets.UTF_8).length <= 256;
    }

    private static Boolean booleanValue(String value) {
        if (value == null || value.isBlank()) return null;
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "true", "1", "yes" -> true;
            case "false", "0", "no" -> false;
            default -> throw new IllegalArgumentException("invalid TALON zone boolean");
        };
    }

    /** The environment's optional overrides and a fallback used by discovery. */
    static final class Policy {
        private final String zone;
        private final Boolean affinity;
        private boolean explicit;
        private Supplier<String> discover;
        private String nodeZone;

        private Policy(String zone, Boolean affinity, Supplier<String> discover) {
            if (zone != null && !validZone(zone)) {
                throw new IllegalArgumentException("zone must contain 1..=256 bytes");
            }
            this.zone = zone;
            this.affinity = affinity;
            this.discover = discover;
        }

        static Policy explicit(ZoneOptions options) {
            Policy policy = new Policy(options.zone(), options.affinity(), null);
            policy.explicit = true;
            return policy;
        }

        static Policy fromEnvironment(Function<String, String> get) {
            return fromEnvironment(get, () -> KubernetesZone.resolve(get));
        }

        static Policy fromEnvironment(Function<String, String> get, Supplier<String> discover) {
            String zone = environmentZone(get);
            Boolean affinity = booleanValue(get.apply("TALON_ZONE_AFFINITY"));
            String node = get.apply("TALON_NODE_NAME");
            String host = get.apply("KUBERNETES_SERVICE_HOST");
            boolean fallback = zone == null && node != null && !node.isBlank() && host != null && !host.isBlank();
            return new Policy(zone, affinity, fallback ? discover : null);
        }

        // Only the client's discovery thread calls this method.
        ZoneOptions resolve(Messages.Discovery view) {
            String resolved = zone == null && !explicit ? view.clientZone() : zone;
            if (resolved == null) {
                if (discover != null) {
                    nodeZone = discover.get();
                    discover = null;
                }
                resolved = nodeZone;
            }
            return new ZoneOptions(resolved == null || !validZone(resolved) ? null : resolved,
                    affinity == null ? view.zoneAffinity() : affinity);
        }
    }
}
