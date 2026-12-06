import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;

/**
 * Peer-to-peer file transfer built on top of the normal data items.
 *
 * A file is split into CHUNK items plus one FILE item that describes it. They are ordinary
 * items in the MessageStore, so they spread exactly like chat messages: direct send first,
 * then the gossip sync repairs anything lost. Any node holding a chunk can serve it - a file
 * survives even after its original sender leaves. No TCP, no client/server.
 *
 * When all chunks of a file are present, it is reassembled, checked against the SHA-256 hash
 * in the FILE item (proves it is byte-for-byte identical), and saved to disk.
 */
public final class FileTransfers {

    public static final int CHUNK_BYTES = 4096;       // keeps each UDP packet ~5.5 KB after base64

    /** Progress of one file on this node. */
    static final class Transfer {
        String fileId;            // msgId of the FILE item
        String name;              // null until the FILE item arrives (chunks may come first)
        long size;
        int chunkCount = -1;
        String sha256;
        final Map<Integer, byte[]> chunks = new HashMap<>();
        boolean saved;

        boolean complete() { return chunkCount >= 0 && chunks.size() == chunkCount; }
    }

    private final Map<String, Transfer> transfers = new LinkedHashMap<>();
    private final File saveDir;

    public FileTransfers(String nick, int port) {
        this.saveDir = new File("received_" + nick + "_" + port);
    }

    // ---------------------------------------------------------------- sending

    /** Split a file into the texts of its FILE item and CHUNK items. fileId is filled in by the caller. */
    public static String fileItemText(String name, long size, int chunkCount, String sha256) {
        return Envelope.sanitize(name).replace(" ", "_") + "|" + size + "|" + chunkCount + "|" + sha256;
    }

    public static String chunkItemText(String fileId, int index, byte[] data, int off, int len) {
        return fileId + "|" + index + "|" + Base64.getEncoder().encodeToString(Arrays.copyOfRange(data, off, off + len));
    }

    public static String sha256(byte[] data) throws Exception {
        byte[] h = MessageDigest.getInstance("SHA-256").digest(data);
        StringBuilder sb = new StringBuilder();
        for (byte b : h) sb.append(String.format("%02x", b));
        return sb.toString();
    }

    // ---------------------------------------------------------------- receiving

    /**
     * Feed every FILE / CHUNK item through here (our own and received ones).
     * @return a status message if something noteworthy happened (file completed / failed), else null.
     */
    public synchronized String accept(ChatItem item) throws Envelope.MalformedPacketException {
        Transfer t;
        if (item.kind == ChatItem.Kind.FILE) {
            String[] f = item.text.split("\\|", 4);
            if (f.length != 4) throw new Envelope.MalformedPacketException("bad FILE item");
            t = transfers.computeIfAbsent(item.msgId(), k -> new Transfer());
            t.fileId = item.msgId();
            t.name = f[0];
            try {
                t.size = Long.parseLong(f[1]);
                t.chunkCount = Integer.parseInt(f[2]);
            } catch (NumberFormatException e) {
                throw new Envelope.MalformedPacketException("bad FILE numbers");
            }
            t.sha256 = f[3];
        } else if (item.kind == ChatItem.Kind.CHUNK) {
            String[] f = item.text.split("\\|", 3);
            if (f.length != 3) throw new Envelope.MalformedPacketException("bad CHUNK item");
            t = transfers.computeIfAbsent(f[0], k -> new Transfer());   // chunk before its FILE item is fine
            t.fileId = f[0];
            try {
                t.chunks.put(Integer.parseInt(f[1]), Base64.getDecoder().decode(f[2]));
            } catch (IllegalArgumentException e) {
                throw new Envelope.MalformedPacketException("bad CHUNK data");
            }
        } else {
            return null;
        }
        return trySave(t);
    }

    private String trySave(Transfer t) {
        if (t == null || t.saved || !t.complete()) return null;
        try {
            byte[] all = new byte[(int) t.size];
            int pos = 0;
            for (int i = 0; i < t.chunkCount; i++) {
                byte[] c = t.chunks.get(i);
                System.arraycopy(c, 0, all, pos, c.length);
                pos += c.length;
            }
            if (pos != t.size) return "! file '" + t.name + "' size mismatch - waiting for repair";
            if (!sha256(all).equals(t.sha256)) return "! file '" + t.name + "' failed SHA-256 check";
            saveDir.mkdirs();
            Path out = new File(saveDir, t.name).toPath();
            Files.write(out, all);
            t.saved = true;
            return "* file '" + t.name + "' complete (" + t.chunkCount + " chunks, SHA-256 verified) -> saved to " + out;
        } catch (Exception e) {
            return "! could not save '" + t.name + "': " + e;
        }
    }

    /** One line per known file, for the /files command. */
    public synchronized List<String> status() {
        List<String> lines = new ArrayList<>();
        for (Transfer t : transfers.values()) {
            String name = t.name == null ? "(waiting for description)" : t.name;
            String total = t.chunkCount < 0 ? "?" : String.valueOf(t.chunkCount);
            lines.add(String.format("  %-28s %8s bytes  %5d/%s chunks  %s", name, t.chunkCount < 0 ? "?" : t.size,
                    t.chunks.size(), total, t.saved ? "SAVED" : (t.complete() ? "complete" : "in progress")));
        }
        return lines;
    }

    public synchronized void clear() { transfers.clear(); }
}