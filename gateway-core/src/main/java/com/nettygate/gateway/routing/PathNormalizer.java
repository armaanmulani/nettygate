package com.nettygate.gateway.routing;

import java.net.URI;

public final class PathNormalizer {

    private PathNormalizer() {}

    /**
     * Strips query string, collapses duplicate slashes, resolves '.' and '..',
     * and removes trailing slashes (except for root "/").
     */
    public static String normalize(String rawUri) {
        if (rawUri == null || rawUri.isBlank()) {
            return "/";
        }
        int queryIdx = rawUri.indexOf('?');
        String pathOnly = queryIdx >= 0 ? rawUri.substring(0, queryIdx) : rawUri;
        if (pathOnly.isEmpty()) {
            return "/";
        }

        // Collapse multiple slashes ("//api///v1" -> "/api/v1")
        String collapsed = pathOnly.replaceAll("/{2,}", "/");
        if (!collapsed.startsWith("/")) {
            collapsed = "/" + collapsed;
        }

        // Resolve '.' and '..' safely
        String resolved;
        try {
            resolved = URI.create(collapsed).normalize().getPath();
            if (resolved == null || resolved.isEmpty()) {
                resolved = "/";
            }
        } catch (IllegalArgumentException e) {
            // Fallback for unencoded characters in URI
            resolved = collapsed;
        }

        if (resolved.length() > 1 && resolved.endsWith("/")) {
            resolved = resolved.substring(0, resolved.length() - 1);
        }
        return resolved;
    }

    public static String normalizePrefix(String prefix) {
        if (prefix == null || prefix.isBlank() || "/".equals(prefix.trim())) {
            return "/";
        }
        String p = prefix.trim().replaceAll("/{2,}", "/");
        if (!p.startsWith("/")) {
            p = "/" + p;
        }
        if (p.length() > 1 && p.endsWith("/")) {
            p = p.substring(0, p.length() - 1);
        }
        return p;
    }

    public static String stripPrefix(String rawUri, String normalizedPrefix) {
        if ("/".equals(normalizedPrefix)) {
            return rawUri;
        }
        int queryIdx = rawUri.indexOf('?');
        String pathOnly = queryIdx >= 0 ? rawUri.substring(0, queryIdx) : rawUri;
        String queryPart = queryIdx >= 0 ? rawUri.substring(queryIdx) : "";

        String normalizedPath = normalize(pathOnly);
        if (normalizedPath.startsWith(normalizedPrefix)) {
            String remainder = normalizedPath.substring(normalizedPrefix.length());
            if (remainder.isEmpty()) {
                remainder = "/";
            } else if (!remainder.startsWith("/")) {
                remainder = "/" + remainder;
            }
            return remainder + queryPart;
        }
        return rawUri;
    }
}