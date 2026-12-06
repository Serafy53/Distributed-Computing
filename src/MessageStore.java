import java.util.*;

public final class MessageStore {

    private final Map<String, ChatItem> byId = new HashMap<>();          // the index
    private final TreeSet<ChatItem> ordered = new TreeSet<>();           // sorted by compareTo
    private final Map<String, TreeSet<Long>> seqsByAuthor = new HashMap<>();  // for gap detection

    /** @return true if new, false if we already had it */
    public synchronized boolean add(ChatItem item) {
        if (byId.containsKey(item.msgId())) return false;
        byId.put(item.msgId(), item);
        ordered.add(item);
        seqsByAuthor.computeIfAbsent(item.authorUuid, k -> new TreeSet<>()).add(item.seq);
        return true;
    }

    public synchronized ChatItem get(String msgId) { return byId.get(msgId); }

    public synchronized int size() { return byId.size(); }

    public synchronized List<ChatItem> orderedItems() { return new ArrayList<>(ordered); }

    public synchronized boolean isLast(ChatItem item) { return !ordered.isEmpty() && ordered.last() == item; }

    // ---- used in Stage 5 (sync) ----

    /** "authorUuid=maxSeq,authorUuid=maxSeq,..." - a summary of what we hold */
    public synchronized String digest() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, TreeSet<Long>> e : seqsByAuthor.entrySet()) {
            if (sb.length() > 0) sb.append(',');
            sb.append(e.getKey()).append('=').append(e.getValue().last());
        }
        return sb.toString();
    }

    /** Compare a peer's digest with ours, return msgIds we're missing (up to limit) */
    public synchronized List<String> missingFrom(String digest, int limit) {
        List<String> missing = new ArrayList<>();
        if (digest == null || digest.isEmpty()) return missing;
        for (String entry : digest.split(",")) {
            String[] kv = entry.split("=");
            if (kv.length != 2) continue;
            long theirMax;
            try { theirMax = Long.parseLong(kv[1]); } catch (NumberFormatException e) { continue; }
            TreeSet<Long> have = seqsByAuthor.getOrDefault(kv[0], new TreeSet<>());
            for (long s = 1; s <= theirMax && missing.size() < limit; s++) {
                if (!have.contains(s)) missing.add(kv[0] + ":" + s);
            }
        }
        return missing;
    }

    /** Search the index: items whose text or author contains 'term' (case-insensitive), in order. */
    public synchronized List<ChatItem> search(String term) {
        String t = term.toLowerCase();
        List<ChatItem> found = new ArrayList<>();
        for (ChatItem i : ordered) {
            if (i.text.toLowerCase().contains(t) || i.authorNick.toLowerCase().contains(t)) found.add(i);
        }
        return found;
    }

    public synchronized void clear() {
        byId.clear();
        ordered.clear();
        seqsByAuthor.clear();
    }
}