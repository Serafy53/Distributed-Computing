import java.nio.charset.StandardCharsets;

public class Envelope {
    public static final String MAGIC = "P2PCHAT1";
    public static final String SEP = "|";

    public enum Type {
        HELLO,
        HELLO_ACK,
        HEARTBEAT,
        PEERS,
        ITEM,
        SYNC_REQ,
        BYE,
        DISCOVER
    }

    public final Type type;
    public final String fromUuid;
    public final String fromNick;
    public final String body;

    public Envelope(Type type, String fromUuid, String fromNick, String body) {
        this.type = type;
        this.fromUuid = fromUuid;
        this.fromNick = fromNick;
        this.body = body == null ? "" : body;
    }

    public byte[] toBytes() {
        String s = MAGIC + SEP + type.name() + SEP + fromUuid + SEP + fromNick + SEP + body;
        return s.getBytes(StandardCharsets.UTF_8);
    }

    public static Envelope parse(byte[] data, int length) throws MalformedPacketException {
        String s = new String(data, 0, length, StandardCharsets.UTF_8);
        String[] f = s.split("\\" + SEP, 5);
        if (f.length != 5) {
            throw new MalformedPacketException("wrong field count " + f.length);
        }
        if (!MAGIC.equals(f[0])) {
            throw new MalformedPacketException("bad magic");
        }
        Type t;
        try {
            t = Type.valueOf(f[1]);
        } catch (IllegalArgumentException e) {
            throw new MalformedPacketException("unknown type: " + f[1]);
        }
        if (f[2].isEmpty()) {
            throw new MalformedPacketException("missing sender id");
        }
        return new Envelope(t, f[2], f[3], f[4]);
    }

    public static String sanitize(String s) {
        return s.replace(SEP, "/").replace(",", " ").replace(";", " ").replace("\n", " ").trim();
    }

    public static class MalformedPacketException extends Exception {
        public MalformedPacketException(String message) {
            super(message);
        }
    }
}
