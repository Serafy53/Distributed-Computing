import java.io.IOException;
import java.net.*;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * The bottom of our middleware: a single UDP socket used for both sending and receiving
 * (so the source port of everything we send is our listening port, and peers can reply to it).
 *
 * Also provides:
 *  - failure simulation: randomly drop a percentage of outgoing packets
 *  - statistics: packets/bytes per message category, used to measure synchronisation cost
 *  - malformed packet handling: bad packets are counted and dropped, never crash the node
 */
public final class Transport {

    private final DatagramSocket socket;
    private final Random random = new Random();
    private volatile int dropPercent = 0;

    private final Map<String, long[]> sentStats = new TreeMap<>();     // label -> {packets, bytes}
    private final Map<String, long[]> recvStats = new TreeMap<>();
    private final AtomicLong malformed = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();

    public Transport(int port) throws SocketException {
        socket = new DatagramSocket(port);
        socket.setReceiveBufferSize(4 * 1024 * 1024);   // room for bursts of file chunks (Windows default is tiny)
        socket.setSendBufferSize(4 * 1024 * 1024);
    }

    public int localPort() { return socket.getLocalPort(); }

    public void setDropPercent(int p) { dropPercent = Math.max(0, Math.min(100, p)); }
    public int getDropPercent() { return dropPercent; }

    /** Send an envelope. 'label' is just for statistics (e.g. "ITEM" vs "ITEM(sync)"). */
    public void send(Envelope env, InetSocketAddress to, String label) {
        if (dropPercent > 0 && random.nextInt(100) < dropPercent) {
            dropped.incrementAndGet();     // simulated unreliable link
            return;
        }
        sendRaw(env.toBytes(), to, label);
    }

    public void send(Envelope env, InetSocketAddress to) { send(env, to, env.type.name()); }

    /** Bypasses the envelope - used to deliberately send junk for testing. */
    public void sendRaw(byte[] data, InetSocketAddress to, String label) {
        try {
            socket.send(new DatagramPacket(data, data.length, to));
            record(sentStats, label, data.length);
        } catch (IOException e) {
            // An unreachable peer must not crash us; liveness is handled by heartbeats.
        }
    }

    /** Starts the receive loop on a daemon thread. Handler gets every valid envelope. */
    public void start(BiConsumer<Envelope, InetSocketAddress> handler) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[65507];   // max UDP payload
            while (!socket.isClosed()) {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                try {
                    socket.receive(packet);
                } catch (IOException e) {
                    if (socket.isClosed()) break;
                    continue;
                }
                InetSocketAddress from = new InetSocketAddress(packet.getAddress(), packet.getPort());
                try {
                    Envelope env = Envelope.parse(packet.getData(), packet.getLength());
                    record(recvStats, env.type.name(), packet.getLength());
                    handler.accept(env, from);
                } catch (Envelope.MalformedPacketException e) {
                    malformed.incrementAndGet();
                    Node.log("! dropped malformed packet from " + from + " (" + e.getMessage() + ")");
                } catch (RuntimeException e) {
                    // A bug in handling one packet must never kill the receive loop.
                    malformed.incrementAndGet();
                    Node.log("! error handling packet from " + from + ": " + e);
                }
            }
        }, "udp-receive");
        t.setDaemon(true);
        t.start();
    }

    public void close() { socket.close(); }

    private void record(Map<String, long[]> stats, String label, int bytes) {
        synchronized (stats) {
            long[] v = stats.computeIfAbsent(label, k -> new long[2]);
            v[0]++;
            v[1] += bytes;
        }
    }

    public String statsReport() {
        StringBuilder sb = new StringBuilder();
        long chatBytes = 0, totalBytes = 0;
        sb.append(String.format("  %-12s %10s %12s   %10s %12s%n", "type", "sent pkts", "sent bytes", "recv pkts", "recv bytes"));
        TreeMap<String, Boolean> labels = new TreeMap<>();
        synchronized (sentStats) { for (String k : sentStats.keySet()) labels.put(k, true); }
        synchronized (recvStats) { for (String k : recvStats.keySet()) labels.put(k, true); }
        for (String k : labels.keySet()) {
            long[] s, r;
            synchronized (sentStats) { s = sentStats.getOrDefault(k, new long[2]).clone(); }
            synchronized (recvStats) { r = recvStats.getOrDefault(k, new long[2]).clone(); }
            sb.append(String.format("  %-12s %10d %12d   %10d %12d%n", k, s[0], s[1], r[0], r[1]));
            totalBytes += s[1];
            if (k.equals("ITEM")) chatBytes += s[1];
        }
        sb.append(String.format("  malformed packets received: %d, simulated drops: %d%n", malformed.get(), dropped.get()));
        if (totalBytes > 0) {
            sb.append(String.format("  sync/control overhead: %.1f%% of bytes sent (new chat items: %d bytes, total: %d bytes)%n",
                    100.0 * (totalBytes - chatBytes) / totalBytes, chatBytes, totalBytes));
        }
        return sb.toString();
    }
}