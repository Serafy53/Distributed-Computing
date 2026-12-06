import java.util.*;

/**
 * Local copy of all data items, indexed by msgId. Thread-safe (all methods synchronized)
 * because the receive thread, console thread and timer thread all use it.
 */
public final class MessageStore {

    private final Map<String, ChatItem> byId = new HashMap<>();
    private final TreeSet<ChatItem> ordered = new TreeSet<>();
    /** For each author, the set of seq numbers we hold - used to find gaps. */
    private final Map<String, TreeSet<Long>> seqsByAuthor = new HashMap<>();

    /** @return true if the item was new (not a duplicate). */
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

    /** Is this item the newest in the total order? (if not, it arrived "late") */
    public synchronized boolean isLast(ChatItem item) { return !ordered.isEmpty() && ordered.last() == item; }

    /** Is this the newest *visible* item (ignoring file chunks)? If not, it arrived "late". */
    public synchronized boolean isLatestVisible(ChatItem item) {
        for (ChatItem i : ordered.descendingSet()) {
            if (i.kind != ChatItem.Kind.CHUNK) return i == item;
        }
        return false;
    }

    /**
     * Digest of what we hold: "authorUuid=maxSeq,authorUuid=maxSeq,..."
     * Sent in every heartbeat so peers can tell whether they are missing anything.
     */
    public synchronized String digest() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, TreeSet<Long>> e : seqsByAuthor.entrySet()) {
            if (sb.length() > 0) sb.append(',');
            sb.append(e.getKey()).append('=').append(e.getValue().last());
        }
        return sb.toString();
    }

    /**
     * Given a peer's digest, return msgIds we are missing (up to 'limit').
     * Also finds holes below our own max, e.g. we hold 1,2,4 -> 3 is missing.
     */
    public synchronized List<String> missingFrom(String digest, int limit) {
        List<String> missing = new ArrayList<>();
        if (digest == null || digest.isEmpty()) return missing;
        for (String entry : digest.split(",")) {
            String[] kv = entry.split("=");
            if (kv.length != 2) continue;               // ignore malformed entries
            long theirMax;
            try { theirMax = Long.parseLong(kv[1]); } catch (NumberFormatException e) { continue; }
            TreeSet<Long> have = seqsByAuthor.getOrDefault(kv[0], new TreeSet<>());
            for (long s = 1; s <= theirMax && missing.size() < limit; s++) {
                if (!have.contains(s)) missing.add(kv[0] + ":" + s);
            }
        }
        return missing;
    }

    /** Search the index: every item whose text or author contains 'term' (case-insensitive), in order. */
    public synchronized List<ChatItem> search(String term) {
        String t = term.toLowerCase();
        List<ChatItem> found = new ArrayList<>();
        for (ChatItem i : ordered) {
            if (i.kind == ChatItem.Kind.CHUNK) continue;           // file data isn't searchable text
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