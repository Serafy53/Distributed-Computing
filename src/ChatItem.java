public final class ChatItem implements Comparable<ChatItem> {

    public final String authorUuid;
    public final String authorNick;
    public final long seq;
    public final long lamport;
    public final long wallMillis;   // display only, never used for ordering
    public final String text;

    public ChatItem(String authorUuid, String authorNick, long seq, long lamport, long wallMillis, String text) {
        this.authorUuid = authorUuid;
        this.authorNick = authorNick;
        this.seq = seq;
        this.lamport = lamport;
        this.wallMillis = wallMillis;
        this.text = text;
    }

    public String msgId() { return authorUuid + ":" + seq; }

    public String serialize() {
        return authorUuid + "|" + authorNick + "|" + seq + "|" + lamport + "|" + wallMillis + "|" + text;
    }

    public static ChatItem parse(String s) throws Envelope.MalformedPacketException {
        String[] f = s.split("\\|", 6);
        if (f.length != 6) throw new Envelope.MalformedPacketException("bad item field count");
        try {
            long seq = Long.parseLong(f[2]);
            long lamport = Long.parseLong(f[3]);
            long wall = Long.parseLong(f[4]);
            if (seq < 1 || lamport < 0) throw new Envelope.MalformedPacketException("bad item numbers");
            return new ChatItem(f[0], f[1], seq, lamport, wall, f[5]);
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