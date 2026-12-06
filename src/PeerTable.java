import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public final class PeerTable {

    public static final long TIMEOUT_MS = 5000;

    public static final class Peer {
        public final String uuid;
        public volatile String nick;
        public volatile InetSocketAddress addr;
        public volatile long lastSeen;
        public volatile boolean alive;

        Peer(String uuid, String nick, InetSocketAddress addr) {
            this.uuid = uuid;
            this.nick = nick;
            this.addr = addr;
            this.lastSeen = System.currentTimeMillis();
            this.alive = true;
        }

        public String label() { return nick + "#" + uuid.substring(0, 8); }
    }

    private final Map<String, Peer> peers = new ConcurrentHashMap<>();

    public Peer get(String uuid) { return peers.get(uuid); }

    public boolean contains(String uuid) { return peers.containsKey(uuid); }

    public enum Seen { NEW, REVIVED, OK }

    /** Record that we heard from a peer. */
    public Seen heardFrom(String uuid, String nick, InetSocketAddress addr) {
        Peer p = peers.get(uuid);
        if (p == null) {
            peers.put(uuid, new Peer(uuid, nick, addr));
            return Seen.NEW;
        }
        p.lastSeen = System.currentTimeMillis();
        p.addr = addr;
        if (nick != null && !nick.isEmpty()) p.nick = nick;
        if (!p.alive) { p.alive = true; return Seen.REVIVED; }
        return Seen.OK;
    }

    /** Add a peer learned second-hand (gossip). */
    public boolean addIfUnknown(String uuid, String nick, InetSocketAddress addr) {
        return peers.putIfAbsent(uuid, new Peer(uuid, nick, addr)) == null;
    }

    public void markDead(String uuid) {
        Peer p = peers.get(uuid);
        if (p != null) p.alive = false;
    }

    /** Marks timed-out peers dead and returns them. */
    public List<Peer> expire() {
        long now = System.currentTimeMillis();
        List<Peer> expired = new ArrayList<>();
        for (Peer p : peers.values()) {
            if (p.alive && now - p.lastSeen > TIMEOUT_MS) {
                p.alive = false;
                expired.add(p);
            }
        }
        return expired;
    }

    public List<Peer> alive() {
        List<Peer> l = new ArrayList<>();
        for (Peer p : peers.values()) if (p.alive) l.add(p);
        return l;
    }

    public Collection<Peer> all() { return peers.values(); }

    /** Live peers as "uuid,nick,host,port;uuid,nick,host,port" */
    public String serializeAlive() {
        StringBuilder sb = new StringBuilder();
        for (Peer p : alive()) {
            if (sb.length() > 0) sb.append(';');
            sb.append(p.uuid).append(',').append(p.nick).append(',')
                    .append(p.addr.getAddress().getHostAddress()).append(',').append(p.addr.getPort());
        }
        return sb.toString();
    }
}