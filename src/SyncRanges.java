import java.util.*;

/**
 * Compact encoding for SYNC_REQ bodies.
 *
 * Missing items are usually runs of consecutive numbers from the same author (e.g. chunks 1..100
 * of a file), so instead of listing every full msgId:
 *     "aaaa-uuid:1,aaaa-uuid:2,aaaa-uuid:3,...,aaaa-uuid:100"     (~4 KB)
 * we send each author once with number ranges:
 *     "aaaa-uuid=1-100"                                            (~45 bytes)
 * Several authors are separated by ';', several ranges by ','  e.g. "a-uuid=1-5,9;b-uuid=3"
 */
public final class SyncRanges {

    private SyncRanges() { }

    public static String encode(List<String> msgIds) {
        Map<String, TreeSet<Long>> byAuthor = new LinkedHashMap<>();
        for (String id : msgIds) {
            int c = id.lastIndexOf(':');
            if (c < 0) continue;
            try {
                byAuthor.computeIfAbsent(id.substring(0, c), k -> new TreeSet<>()).add(Long.parseLong(id.substring(c + 1)));
            } catch (NumberFormatException ignored) { }
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, TreeSet<Long>> e : byAuthor.entrySet()) {
            if (sb.length() > 0) sb.append(';');
            sb.append(e.getKey()).append('=');
            Long start = null, prev = null;
            boolean first = true;
            for (long n : e.getValue()) {
                if (start == null) { start = prev = n; continue; }
                if (n == prev + 1) { prev = n; continue; }
                if (!first) sb.append(','); first = false;
                sb.append(start.equals(prev) ? String.valueOf(start) : start + "-" + prev);
                start = prev = n;
            }
            if (start != null) {
                if (!first) sb.append(',');
                sb.append(start.equals(prev) ? String.valueOf(start) : start + "-" + prev);
            }
        }
        return sb.toString();
    }

    /** @param max refuse requests that expand to more than this many ids (protects against abuse) */
    public static List<String> decode(String body, int max) throws Envelope.MalformedPacketException {
        List<String> ids = new ArrayList<>();
        if (body.isEmpty()) return ids;
        for (String part : body.split(";")) {
            String[] kv = part.split("=", 2);
            if (kv.length != 2 || kv[0].isEmpty()) throw new Envelope.MalformedPacketException("bad sync range entry");
            for (String r : kv[1].split(",")) {
                try {
                    long a, b;
                    int dash = r.indexOf('-');
                    if (dash < 0) { a = b = Long.parseLong(r); }
                    else { a = Long.parseLong(r.substring(0, dash)); b = Long.parseLong(r.substring(dash + 1)); }
                    if (a < 1 || b < a) throw new Envelope.MalformedPacketException("bad range " + r);
                    for (long n = a; n <= b; n++) {
                        if (ids.size() >= max) throw new Envelope.MalformedPacketException("sync request too large");
                        ids.add(kv[0] + ":" + n);
                    }
                } catch (NumberFormatException e) {
                    throw new Envelope.MalformedPacketException("bad range number " + r);
                }
            }
        }
        return ids;
    }
}
