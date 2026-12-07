import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A peer in the chat network. Every node is identical (true peer-to-peer):
 * any node can be the bootstrap contact for a new joiner, and any node can fail.
 *
 * Usage: java Node <port> <nickname> [bootstrapHost:port] [--net name]
 *
 * How data spreads:
 *  1. A new chat item is sent directly to every live peer (fast path).
 *  2. Every heartbeat carries a digest (per-author highest seq held). A receiver that
 *     is behind sends SYNC_REQ for the missing msgIds (anti-entropy / repair path).
 *     This one mechanism handles lost packets, late joiners, rebuilds, and partition healing.
 */
public final class Node {

    static final long HEARTBEAT_MS = 1000;
    static final long PEER_GOSSIP_MS = 5000;
    static final long DEAD_PING_MS = 5000;
    static final int SYNC_BATCH = 100;      // max msgIds requested in one SYNC_REQ
    static final long REQUEST_TIMEOUT_MS = 1500;  // don't re-ask for an item for this long

    final String uuid = UUID.randomUUID().toString();
    final String nick;
    final Transport transport;
    final PeerTable peers = new PeerTable();
    final MessageStore store = new MessageStore();
    final Set<String> blocked = ConcurrentHashMap.newKeySet();   // simulated partition
    final InetSocketAddress bootstrap;
    final String network;                                         // chat network name
    Discovery discovery;                                          // null if multicast unavailable
    final FileTransfers files;
    WebInterface web;                                             // external HTTP interface, null if off

    /** msgId -> when we last asked for it. Stops us asking twice (or asking two peers) for the same item. */
    private final Map<String, Long> requested = new ConcurrentHashMap<>();

    private final AtomicLong nextSeq = new AtomicLong(1);
    private long lamport = 0;                                   // guarded by 'this'
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(1);
    private volatile ScheduledFuture<?> robotTask;

    Node(int port, String nick, InetSocketAddress bootstrap, String network) throws Exception {
        this.nick = Envelope.sanitize(nick);
        this.transport = new Transport(port);
        this.bootstrap = bootstrap;
        this.network = Envelope.sanitize(network);
        this.files = new FileTransfers(this.nick, port);
    }

    // ------------------------------------------------------------------ lifecycle

    void start() {
        transport.start(this::handle);
        try {
            discovery = new Discovery();
            discovery.start(this::onDiscover);
        } catch (Exception e) {
            log("! network discovery unavailable (" + e.getMessage() + ") - use a bootstrap address");
        }
        timer.scheduleAtFixedRate(this::safeTick, HEARTBEAT_MS, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
        log("* node " + nick + "#" + uuid.substring(0, 8) + " listening on UDP port " + transport.localPort());
        log("* full id: " + uuid);
        log("* chat network: '" + network + "'");
        if (bootstrap != null) {
            log("* joining via " + bootstrap);
            send(Envelope.Type.HELLO, "", bootstrap);
        } else if (discovery != null) {
            log("* no bootstrap given - searching the local network for '" + network + "'...");
            discover();
        }
        log("* type /help for commands");
    }

    void quit() {
        for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.BYE, "", p.addr);
        if (discovery != null) discovery.close();
        if (web != null) web.stop();
        timer.shutdownNow();
        transport.close();
    }

    // ------------------------------------------------------------------ periodic work

    private long ticks = 0;

    private void safeTick() {
        try { tick(); } catch (RuntimeException e) { log("! timer error: " + e); }
    }

    private void tick() {
        ticks++;
        String digest = store.digest();

        // heartbeat (with data digest) to all live peers
        for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.HEARTBEAT, digest, p.addr);

        // occasionally ping dead peers, so we notice if they come back (partition healing)
        if (ticks % (DEAD_PING_MS / HEARTBEAT_MS) == 0) {
            for (PeerTable.Peer p : peers.all()) if (!p.alive && !blocked.contains(p.uuid)) send(Envelope.Type.HEARTBEAT, digest, p.addr);
        }

        // gossip our peer list so nodes discover each other
        if (ticks % (PEER_GOSSIP_MS / HEARTBEAT_MS) == 0) {
            String list = peers.serializeAlive();
            for (PeerTable.Peer p : peers.alive()) send(Envelope.Type.PEERS, list, p.addr);
        }

        // if we have no live peers, keep trying to join (bootstrap if given, else discovery)
        if (peers.alive().isEmpty()) {
            if (bootstrap != null && ticks % 2 == 0) send(Envelope.Type.HELLO, "", bootstrap);
            else if (bootstrap == null && discovery != null && ticks % 5 == 0) discover();
        }

        // forget old outstanding requests (so a lost reply gets re-requested)
        long now = System.currentTimeMillis();
        requested.values().removeIf(t -> now - t > REQUEST_TIMEOUT_MS);

        // detect failed nodes (crash / force quit / network loss)
        for (PeerTable.Peer p : peers.expire()) {
            log("* " + p.label() + " has gone silent - marked as disconnected");
        }
    }

    // ------------------------------------------------------------------ discovery

    /** Multicast "is the network '<name>' here?" */
    void discover() {
        if (discovery != null) discovery.announce(transport, new Envelope(Envelope.Type.DISCOVER, uuid, nick, network));
    }

    /** Someone on the LAN is looking for a network. If it's ours, introduce ourselves. */
    void onDiscover(Envelope env, InetSocketAddress from) {
        if (env.fromUuid.equals(uuid) || blocked.contains(env.fromUuid)) return;
        if (!env.body.equals(network)) return;                     // a different chat network
        if (peers.contains(env.fromUuid) && peers.get(env.fromUuid).alive) return;
        log("* " + env.fromNick + " is looking for '" + network + "' - saying hello");
        send(Envelope.Type.HELLO, "", from);
    }

    // ------------------------------------------------------------------ receiving

    void handle(Envelope env, InetSocketAddress from) {
        if (env.fromUuid.equals(uuid)) return;                 // our own packet echoed back
        if (blocked.contains(env.fromUuid)) return;           // simulated partition

        if (env.type == Envelope.Type.BYE) {
            PeerTable.Peer p = peers.get(env.fromUuid);
            if (p != null && p.alive) {
                peers.markDead(env.fromUuid);
                log("* " + p.label() + " left the chat");
            }
            return;
        }

        switch (peers.heardFrom(env.fromUuid, Envelope.sanitize(env.fromNick), from)) {
            case NEW -> log("* " + peers.get(env.fromUuid).label() + " joined (" + from + ")");
            case REVIVED -> log("* " + peers.get(env.fromUuid).label() + " reconnected");
            case OK -> { }
        }

        switch (env.type) {
            case HELLO -> send(Envelope.Type.HELLO_ACK, peers.serializeAlive(), from);
            case HELLO_ACK, PEERS -> learnPeers(env.body);
            case HEARTBEAT -> requestMissing(env.body, from);
            case SYNC_REQ -> {
                try {
                    for (String id : SyncRanges.decode(env.body, 10 * SYNC_BATCH)) {
                        ChatItem item = store.get(id);
                        if (item != null) {
                            transport.send(new Envelope(Envelope.Type.ITEM, uuid, nick, item.serialize()), from, "ITEM(sync)");
                        }
                    }
                } catch (Envelope.MalformedPacketException e) {
                    log("! dropped malformed sync request from " + from + " (" + e.getMessage() + ")");
                }
            }
            case ITEM -> {
                try {
                    receiveItem(ChatItem.parse(env.body));
                } catch (Envelope.MalformedPacketException e) {
                    log("! dropped malformed item from " + from + " (" + e.getMessage() + ")");
                }
            }
            default -> { }
        }
    }

    /**
     * Compare a peer's digest with our store and ask for what we lack - but never for an item we
     * already asked for in the last few seconds (its reply may still be on the way, possibly from
     * a different peer). If a reply really was lost, the request times out and is asked again.
     */
    private void requestMissing(String digest, InetSocketAddress from) {
        long now = System.currentTimeMillis();
        List<String> ask = new ArrayList<>();
        for (String id : store.missingFrom(digest, 20 * SYNC_BATCH)) {
            Long last = requested.get(id);
            if (last != null && now - last < REQUEST_TIMEOUT_MS) continue;    // already in flight
            ask.add(id);
            requested.put(id, now);
            if (ask.size() == SYNC_BATCH) break;
        }
        if (!ask.isEmpty()) send(Envelope.Type.SYNC_REQ, SyncRanges.encode(ask), from);
    }

    private void learnPeers(String list) {
        if (list.isEmpty()) return;
        for (String entry : list.split(";")) {
            String[] f = entry.split(",");
            if (f.length != 4 || f[0].equals(uuid) || peers.contains(f[0])) continue;
            try {
                InetSocketAddress addr = new InetSocketAddress(InetAddress.getByName(f[2]), Integer.parseInt(f[3]));
                if (peers.addIfUnknown(f[0], f[1], addr)) {
                    log("* discovered " + f[1] + "#" + f[0].substring(0, Math.min(8, f[0].length())) + " via gossip (" + addr + ")");
                    send(Envelope.Type.HELLO, "", addr);       // introduce ourselves
                }
            } catch (Exception e) {
                // bad entry in someone's list - ignore it
            }
        }
    }

    private void receiveItem(ChatItem item) {
        synchronized (this) { lamport = Math.max(lamport, item.lamport); }
        requested.remove(item.msgId());
        if (store.add(item)) {
            if (item.kind != ChatItem.Kind.CHUNK) display(item, !store.isLatestVisible(item));
            feedFiles(item);
        }
    }

    /** Pass FILE/CHUNK items to the file reassembler and report completed files. */
    private void feedFiles(ChatItem item) {
        try {
            String msg = files.accept(item);
            if (msg != null) log(msg);
        } catch (Envelope.MalformedPacketException e) {
            log("! dropped malformed file item (" + e.getMessage() + ")");
        }
    }

    // ------------------------------------------------------------------ sending

    void send(Envelope.Type type, String body, InetSocketAddress to) {
        transport.send(new Envelope(type, uuid, nick, body), to);
    }

    void post(String text) {
        postItem(ChatItem.Kind.TEXT, text.replace("\n", " "));
    }

    /** Create a new data item of any kind, store it, show it, and send it to every live peer. */
    ChatItem postItem(ChatItem.Kind kind, String text) {
        long ts;
        synchronized (this) { ts = ++lamport; }
        ChatItem item = new ChatItem(uuid, nick, nextSeq.getAndIncrement(), ts, System.currentTimeMillis(), kind, text);
        store.add(item);
        if (kind != ChatItem.Kind.CHUNK) display(item, false);
        Envelope env = new Envelope(Envelope.Type.ITEM, uuid, nick, item.serialize());
        for (PeerTable.Peer p : peers.alive()) transport.send(env, p.addr, "ITEM");
        return item;
    }

    /** Share a file: one FILE item describing it, then CHUNK items. Runs in the background. */
    void sendFile(String path) {
        byte[] data;
        try {
            data = Files.readAllBytes(Path.of(path));
        } catch (Exception e) {
            log("! cannot read file '" + path + "': " + e.getMessage());
            return;
        }
        new Thread(() -> {
            try {
                int n = (data.length + FileTransfers.CHUNK_BYTES - 1) / FileTransfers.CHUNK_BYTES;
                String name = Path.of(path).getFileName().toString();
                ChatItem fileItem = postItem(ChatItem.Kind.FILE,
                        FileTransfers.fileItemText(name, data.length, n, FileTransfers.sha256(data)));
                feedFiles(fileItem);
                for (int i = 0; i < n; i++) {
                    int off = i * FileTransfers.CHUNK_BYTES;
                    int len = Math.min(FileTransfers.CHUNK_BYTES, data.length - off);
                    feedFiles(postItem(ChatItem.Kind.CHUNK, FileTransfers.chunkItemText(fileItem.msgId(), i, data, off, len)));
                    Thread.sleep(2);                              // pace the burst so receivers keep up
                }
                log("* finished sending '" + name + "' (" + n + " chunks) - sync will repair any losses");
            } catch (Exception e) {
                log("! file send failed: " + e);
            }
        }, "file-send").start();
    }

    // ------------------------------------------------------------------ display

    private static final SimpleDateFormat TIME = new SimpleDateFormat("HH:mm:ss");

    static synchronized void log(String s) { System.out.println(s); }

    void display(ChatItem item, boolean late) {
        String time;
        synchronized (TIME) { time = TIME.format(new Date(item.wallMillis)); }
        String who = item.authorUuid.equals(uuid) ? item.authorNick + " (you)" : item.authorNick;
        String content = item.text;
        if (item.kind == ChatItem.Kind.FILE) {
            String[] f = item.text.split("\\|");
            content = f.length >= 3 ? "shared file '" + f[0] + "' (" + f[1] + " bytes, " + f[2] + " chunks)" : "shared a file";
        }
        log((late ? "(late) " : "") + "[" + time + "] <" + who + "> " + content + "   {L=" + item.lamport + "}");
    }

    void history() {
        List<ChatItem> items = store.orderedItems();
        log("----- chat history (" + items.size() + " items, canonical order) -----");
        int shown = 0;
        for (ChatItem i : items) if (i.kind != ChatItem.Kind.CHUNK) { display(i, false); shown++; }
        log("----- (" + shown + " messages/files shown, " + (items.size() - shown) + " file chunks hidden)");
    }

    void showPeers() {
        log("you: " + nick + "#" + uuid.substring(0, 8) + " port " + transport.localPort());
        for (PeerTable.Peer p : peers.all()) {
            long ago = (System.currentTimeMillis() - p.lastSeen) / 1000;
            log(String.format("  %-24s %-22s %s, last heard %ds ago%s", p.label(), p.addr,
                    p.alive ? "ALIVE" : "dead ", ago, blocked.contains(p.uuid) ? " [BLOCKED]" : ""));
        }
    }

    // ------------------------------------------------------------------ robot

    private static final String[] WORDS = {"distributed", "peer", "packet", "consensus", "gossip", "node",
            "latency", "clock", "partition", "replica", "hello", "sync", "udp", "lamport", "network"};

    void robot(long periodMs) {
        if (robotTask != null) robotTask.cancel(false);
        if (periodMs <= 0) { robotTask = null; log("* robot off"); return; }
        Random r = new Random();
        robotTask = timer.scheduleAtFixedRate(() -> {
            StringBuilder sb = new StringBuilder("[robot]");
            for (int i = 0, n = 3 + r.nextInt(6); i < n; i++) sb.append(' ').append(WORDS[r.nextInt(WORDS.length)]);
            post(sb.toString());
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
        log("* robot posting every " + periodMs + " ms");
    }

    // ------------------------------------------------------------------ console

    PeerTable.Peer findPeer(String key) {
        for (PeerTable.Peer p : peers.all()) {
            if (p.uuid.startsWith(key) || p.nick.equalsIgnoreCase(key)) return p;
        }
        return null;
    }

    void command(String line) {
        String[] parts = line.trim().split("\\s+", 2);
        String arg = parts.length > 1 ? parts[1] : "";
        switch (parts[0]) {
            case "/help" -> log("""
                    commands:
                      <text>             send a chat message
                      /history           redraw all messages from local data, in canonical order
                      /find <text>       search the index for messages containing text (or by author)
                      /discover          search the local network for this chat network
                      /send <path>       share a file with the network (peer-to-peer, chunked)
                      /files             show files and transfer progress
                      /web <port>|off    external interface: web page + HTTP API for posting
                      /peers             list known nodes and their status
                      /stats             traffic statistics and synchronisation overhead
                      /robot <ms>|off    automatically post random messages
                      /drop <percent>    simulate an unreliable network (drop outgoing packets)
                      /block <nick|id>   simulate a partition from that node (ignore + don't send)
                      /unblock <nick|id> heal the simulated partition
                      /rebuild           clear local data and re-fetch everything from the network
                      /junk              send a malformed packet to all peers (tests robustness)
                      /quit              leave gracefully (Ctrl+C / kill = crash, also handled)""");
            case "/history" -> history();
            case "/find" -> {
                List<ChatItem> found = store.search(arg);
                log("----- " + found.size() + " match(es) for '" + arg + "' -----");
                for (ChatItem i : found) log("  id " + i.authorUuid.substring(0, 8) + ":" + i.seq + "  <" + i.authorNick + "> " + i.text);
            }
            case "/discover" -> { discover(); log("* discovery request sent"); }
            case "/peers" -> showPeers();
            case "/stats" -> log("traffic for " + nick + " (" + store.size() + " items held):\n" + transport.statsReport());
            case "/robot" -> {
                try { robot(arg.equals("off") ? 0 : Long.parseLong(arg.isEmpty() ? "2000" : arg)); }
                catch (NumberFormatException e) { log("usage: /robot <ms>|off"); }
            }
            case "/drop" -> {
                try { transport.setDropPercent(Integer.parseInt(arg)); log("* dropping " + transport.getDropPercent() + "% of outgoing packets"); }
                catch (NumberFormatException e) { log("usage: /drop <percent>"); }
            }
            case "/block", "/unblock" -> {
                PeerTable.Peer p = findPeer(arg);
                if (p == null) { log("no such peer: " + arg); break; }
                if (parts[0].equals("/block")) { blocked.add(p.uuid); peers.markDead(p.uuid); log("* partitioned from " + p.label()); }
                else { blocked.remove(p.uuid); log("* partition from " + p.label() + " healed"); }
            }
            case "/web" -> {
                if (web != null) { web.stop(); web = null; log("* web interface stopped"); }
                if (arg.equals("off")) break;
                try {
                    int p = Integer.parseInt(arg.isEmpty() ? "8080" : arg);
                    web = new WebInterface(this, p);
                    log("* web interface on http://localhost:" + p + "/  (POST /post, GET /messages)");
                } catch (Exception e) {
                    log("! could not start web interface: " + e.getMessage());
                }
            }
            case "/send" -> sendFile(arg);
            case "/files" -> { log("files known to this node:"); for (String l : files.status()) log(l); }
            case "/rebuild" -> {
                store.clear();
                files.clear();
                requested.clear();
                log("* local data cleared - rebuilding from network via sync...");
            }
            case "/junk" -> {
                byte[] junk = "this is not a valid packet \u0000\u0001".getBytes(StandardCharsets.UTF_8);
                for (PeerTable.Peer p : peers.alive()) transport.sendRaw(junk, p.addr, "JUNK");
                log("* sent junk packet to " + peers.alive().size() + " peers");
            }
            default -> log("unknown command, try /help");
        }
    }

    // ------------------------------------------------------------------ main

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("usage: java Node <port> <nickname> [bootstrapHost:port] [--net name]");
            return;
        }
        int port;
        InetSocketAddress boot = null;
        String net = "lobby";
        try {
            port = Integer.parseInt(args[0]);
            for (int i = 2; i < args.length; i++) {
                if (args[i].equals("--net") && i + 1 < args.length) net = args[++i];
                else {
                    String[] hp = args[i].split(":");
                    if (hp.length != 2) throw new IllegalArgumentException("bootstrap must be host:port, got '" + args[i] + "'");
                    boot = new InetSocketAddress(InetAddress.getByName(hp[0]), Integer.parseInt(hp[1]));
                }
            }
        } catch (Exception e) {
            System.out.println("bad arguments: " + e.getMessage());
            System.out.println("usage: java Node <port> <nickname> [bootstrapHost:port] [--net name]");
            return;
        }
        Node node;
        try {
            node = new Node(port, args[1], boot, net);
        } catch (java.net.BindException e) {
            System.out.println("port " + port + " is already in use - pick another");
            return;
        }
        node.start();

        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isBlank()) continue;
            if (line.equals("/quit")) break;
            if (line.startsWith("/")) node.command(line);
            else node.post(line);
        }
        node.quit();
        log("* bye");
        System.exit(0);
    }
}
