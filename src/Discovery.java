import java.net.*;
import java.util.function.BiConsumer;

public final class Discovery {

    public static final String GROUP = "239.255.42.99";
    public static final int PORT = 45678;

    private final MulticastSocket socket;
    private final InetAddress group;

    public Discovery() throws Exception {
        group = InetAddress.getByName(GROUP);
        socket = new MulticastSocket(PORT);          // lets many nodes share this port
        socket.setTimeToLive(1);                     // stay on the local network
        socket.joinGroup(new InetSocketAddress(group, PORT), null);
    }

    /** Ask "is anyone out there?" - sent from the node's MAIN socket so replies come back to it. */
    public void announce(Transport transport, Envelope env) {
        transport.send(env, new InetSocketAddress(group, PORT), "DISCOVER");
    }

    /** Listen for other nodes' DISCOVER requests. */
    public void start(BiConsumer<Envelope, InetSocketAddress> handler) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[2048];
            while (!socket.isClosed()) {
                try {
                    DatagramPacket p = new DatagramPacket(buf, buf.length);
                    socket.receive(p);
                    Envelope env = Envelope.parse(p.getData(), p.getLength());
                    if (env.type == Envelope.Type.DISCOVER) {
                        handler.accept(env, new InetSocketAddress(p.getAddress(), p.getPort()));
                    }
                } catch (Envelope.MalformedPacketException e) {
                    // not ours - ignore quietly (other programs use multicast too)
                } catch (Exception e) {
                    if (socket.isClosed()) break;
                }
            }
        }, "discovery");
        t.setDaemon(true);
        t.start();
    }

    public void close() { socket.close(); }
}