/**
 * A data item on the network: a chat message, a file description, or a piece of a file.
 *
 * Identity: msgId = authorUuid + ":" + seq, where seq counts 1,2,3... per author.
 *   - globally unique (UUIDs don't collide, and each author never reuses a seq)
 *   - makes gaps detectable: if I hold seq 1,2,4 from an author, I know 3 is missing
 *   - serves as the index key for retrieving the item
 *
 * Ordering: items are totally ordered by (lamport, authorUuid). Lamport clocks
 * respect causality (a reply always sorts after the message it saw), and the
 * uuid tie-break means every node sorts concurrent messages identically.
 */
public final class ChatItem implements Comparable<ChatItem> {

    /** What kind of data item this is. */
    public enum Kind {
        TEXT,    // chat message: text = the message
        FILE,    // file announcement: text = name|sizeBytes|chunkCount|sha256
        CHUNK    // piece of a file: text = fileMsgId|index|base64data
    }

    public final String authorUuid;
    public final String authorNick;
    public final long seq;
    public final long lamport;
    public final long wallMillis;   // display only, never used for ordering (clocks differ between machines)
    public final Kind kind;
    public final String text;

    public ChatItem(String authorUuid, String authorNick, long seq, long lamport, long wallMillis, String text) {
        this(authorUuid, authorNick, seq, lamport, wallMillis, Kind.TEXT, text);
    }

    public ChatItem(String authorUuid, String authorNick, long seq, long lamport, long wallMillis, Kind kind, String text) {
        this.authorUuid = authorUuid;
        this.authorNick = authorNick;
        this.seq = seq;
        this.lamport = lamport;
        this.wallMillis = wallMillis;
        this.kind = kind;
        this.text = text;
    }

    public String msgId() { return authorUuid + ":" + seq; }

    public String serialize() {
        return authorUuid + "|" + authorNick + "|" + seq + "|" + lamport + "|" + wallMillis + "|" + kind + "|" + text;
    }

    public static ChatItem parse(String s) throws Envelope.MalformedPacketException {
        String[] f = s.split("\\|", 7);
        if (f.length != 7) throw new Envelope.MalformedPacketException("bad item field count");
        Kind kind;
        try { kind = Kind.valueOf(f[5]); }
        catch (IllegalArgumentException e) { throw new Envelope.MalformedPacketException("unknown item kind " + f[5]); }
        try {
            long seq = Long.parseLong(f[2]);
            long lamport = Long.parseLong(f[3]);
            long wall = Long.parseLong(f[4]);
            if (seq < 1 || lamport < 0) throw new Envelope.MalformedPacketException("bad item numbers");
            return new ChatItem(f[0], f[1], seq, lamport, wall, kind, f[6]);
        } catch (NumberFormatException e) {
            throw new Envelope.MalformedPacketException("bad item number format");
        }
    }

    @Override
    public int compareTo(ChatItem o) {
        int c = Long.compare(lamport, o.lamport);
        if (c != 0) return c;
        c = authorUuid.compareTo(o.authorUuid);
        if (c != 0) return c;
        return Long.compare(seq, o.seq);
    }
}