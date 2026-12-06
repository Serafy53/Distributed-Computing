import java.net.*;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class Node {

    static final long HEARTBEAT_MS = 1000;
    static final int SYNC_BATCH = 100;   // max items requested in one SYNC_REQ

    private final String uuid = UUID.randomUUID().toString();
    private final String nick;
    private final DatagramSocket socket;
    private final PeerTable peers = new PeerTable();
    private final InetSocketAddress bootstrap;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private long ticks = 0;
    private final MessageStore store = new MessageStore();
    private final AtomicLong nextSeq = new AtomicLong(1); // my next message number
    private long lamport = 0; // my Lamport clock (guarded by 'this')

    public Node(int port, String nick, InetSocketAddress bootstrap) throws SocketException {
        this.socket = new DatagramSocket(port);
        this.nick = Envelope.sanitize(nick);
        this.bootstrap = bootstrap;
    }

    // ---------------------------------------------------------------- startup / shutdown

    private void start() {
        Thread receiver = new Thread(this::receiveLoop);
        receiver.setDaemon(true);
        receiver.start();
        timer.scheduleAtFixedRate(this::tick, HEARTBEAT_MS, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
        System.out.println("I am " + nick + "#" + uuid.substring(0, 8) + " on UDP port " + socket.getLocalPort());
        if (bootstrap != null) send(Envelope.Type.HELLO, "", bootstrap);
    }

    private void quit() {
        for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.BYE, "", p.addr);
        timer.shutdownNow();
        socket.close();
    }

    // ---------------------------------------------------------------- timer thread

    private void tick() {
        try {
            ticks++;
            String digest = store.digest();
            for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.HEARTBEAT, digest, p.addr);

            if (ticks % 5 == 0) {
                String list = peers.serializeAlive();
                for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.PEERS, list, p.addr);
                for (PeerTable.Peer p : peers.all()) if (!p.alive) send(Envelope.Type.HEARTBEAT, digest, p.addr);
            }

            if (bootstrap != null && peers.alive().isEmpty() && ticks % 2 == 0) {
                send(Envelope.Type.HELLO, "", bootstrap);
            }

            for (PeerTable.Peer p : peers.expire()) {
                System.out.println("* " + p.label() + " went silent - marked disconnected");
            }
        } catch (Exception e) {
            System.out.println("timer error: " + e);   // never let the timer thread die
        }
    }

    // ---------------------------------------------------------------- receive thread

    private void receiveLoop() {
        byte[] buf = new byte[65507];
        while (!socket.isClosed()) {
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                socket.receive(packet);
                InetSocketAddress from = new InetSocketAddress(packet.getAddress(), packet.getPort());
                try {
                    handle(Envelope.parse(packet.getData(), packet.getLength()), from);
                } catch (Envelope.MalformedPacketException e) {
                    System.out.println("! dropped malformed packet from " + from + " (" + e.getMessage() + ")");
                }
            } catch (Exception e) {
                if (!socket.isClosed()) System.out.println("receive error: " + e);
            }
        }
    }

    private void handle(Envelope env, InetSocketAddress from) {
        if (env.fromUuid.equals(uuid)) return;

        if (env.type == Envelope.Type.BYE) {
            PeerTable.Peer p = peers.get(env.fromUuid);
            if (p != null && p.alive) {
                peers.markDead(env.fromUuid);
                System.out.println("* " + p.label() + " left the chat");
            }
            return;
        }

        switch (peers.heardFrom(env.fromUuid, Envelope.sanitize(env.fromNick), from)) {
            case NEW -> System.out.println("* " + peers.get(env.fromUuid).label() + " joined (" + from + ")");
            case REVIVED -> System.out.println("* " + peers.get(env.fromUuid).label() + " reconnected");
            case OK -> { }
        }

        switch (env.type) {
            case HELLO -> send(Envelope.Type.HELLO_ACK, peers.serializeAlive(), from);
            case HELLO_ACK, PEERS -> learnPeers(env.body);
            case ITEM -> {
                try {
                    receiveItem(ChatItem.parse(env.body));
                } catch (Envelope.MalformedPacketException e) {
                    System.out.println("! dropped malformed item from " + from + " (" + e.getMessage() + ")");
                }
            }
            case HEARTBEAT -> {
                List<String> missing = store.missingFrom(env.body, SYNC_BATCH);
                if (!missing.isEmpty()) send(Envelope.Type.SYNC_REQ, String.join(",", missing), from);
            }
            case SYNC_REQ -> {
                for (String id : env.body.split(",")) {
                    ChatItem item = store.get(id);
                    if (item != null) send(Envelope.Type.ITEM, item.serialize(), from);
                }
            }
            default -> { }
        }
    }

    private void learnPeers(String list) {
        if (list.isEmpty()) return;
        for (String entry : list.split(";")) {
            String[] f = entry.split(",");
            if (f.length != 4 || f[0].equals(uuid) || peers.contains(f[0])) continue;
            try {
                InetSocketAddress addr = new InetSocketAddress(InetAddress.getByName(f[2]), Integer.parseInt(f[3]));
                if (peers.addIfUnknown(f[0], f[1], addr)) {
                    System.out.println("* discovered " + f[1] + "#" + f[0].substring(0, 8) + " via gossip");
                    send(Envelope.Type.HELLO, "", addr);
                }
            } catch (Exception e) {
                // bad entry in someone's list - skip it
            }
        }
    }

    // ---------------------------------------------------------------- chat items

    private void post(String text) {
        long ts;
        synchronized (this) { ts = ++lamport; }                 // Lamport rule 1: tick before sending
        ChatItem item = new ChatItem(uuid, nick, nextSeq.getAndIncrement(), ts,
                System.currentTimeMillis(), text);
        store.add(item);
        display(item, false);
        for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.ITEM, item.serialize(), p.addr);
    }

    private void receiveItem(ChatItem item) {
        synchronized (this) { lamport = Math.max(lamport, item.lamport); }   // Lamport rule 2
        if (store.add(item)) {                                   // false = duplicate, ignore
            display(item, !store.isLast(item));
        }
    }

    private static final SimpleDateFormat TIME = new SimpleDateFormat("HH:mm:ss");

    private synchronized void display(ChatItem item, boolean late) {
        String who = item.authorUuid.equals(uuid) ? item.authorNick + " (you)" : item.authorNick;
        System.out.println((late ? "(late) " : "") + "[" + TIME.format(new Date(item.wallMillis)) + "] <"
                + who + "> " + item.text + "   {L=" + item.lamport + "}");
    }

    private void history() {
        List<ChatItem> items = store.orderedItems();
        System.out.println("----- history: " + items.size() + " items, canonical order -----");
        for (ChatItem i : items) display(i, false);
        System.out.println("-----");
    }

    // ---------------------------------------------------------------- sending

    private void send(Envelope.Type type, String body, InetSocketAddress to) {
        sendRaw(new Envelope(type, uuid, nick, body).toBytes(), to);
    }

    private void sendRaw(byte[] data, InetSocketAddress to) {
        try {
            socket.send(new DatagramPacket(data, data.length, to));
        } catch (Exception e) {
            // unreachable peer: heartbeats will notice
        }
    }

    private void showPeers() {
        for (PeerTable.Peer p : peers.all()) {
            long ago = (System.currentTimeMillis() - p.lastSeen) / 1000;
            System.out.println("  " + p.label() + "  " + p.addr + "  " + (p.alive ? "ALIVE" : "dead") + "  (heard " + ago + "s ago)");
        }
    }

    // ---------------------------------------------------------------- main

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("usage: java Node <port> <nickname> [peerHost:peerPort]");
            return;
        }
        InetSocketAddress boot = null;
        if (args.length > 2) {
            String[] hp = args[2].split(":");
            boot = new InetSocketAddress(InetAddress.getByName(hp[0]), Integer.parseInt(hp[1]));
        }
        Node node = new Node(Integer.parseInt(args[0]), args[1], boot);
        node.start();

        Scanner keyboard = new Scanner(System.in);
        while (keyboard.hasNextLine()) {
            String line = keyboard.nextLine();
            if (line.equals("/quit")) break;
            if (line.equals("/peers")) { node.showPeers(); continue; }
            if (line.equals("/history")) { node.history(); continue; }
            if (line.equals("/rebuild")) { node.store.clear(); System.out.println("* local data cleared - rebuilding from network..."); continue; }
            if (line.equals("/junk")) {
                byte[] junk = "this is not our protocol".getBytes(StandardCharsets.UTF_8);
                for (PeerTable.Peer p : node.peers.alive()) node.sendRaw(junk, p.addr);
                continue;
            }
            node.post(line);;
        }
        node.quit();
        System.out.println("bye");
        System.exit(0);
    }
}