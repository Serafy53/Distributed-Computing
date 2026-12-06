import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.Scanner;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class Node {

    private final String uuid = UUID.randomUUID().toString();
    private final String nick;
    private final DatagramSocket socket;
    private final Set<InetSocketAddress> peers = ConcurrentHashMap.newKeySet();

    public Node(int port, String nick) throws SocketException {
        this.socket = new DatagramSocket(port);
        this.nick = Envelope.sanitize(nick);
    }

    private void receiveLoop() {
        byte[] buf = new byte[65507];
        while (true) {
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                socket.receive(packet);
                InetSocketAddress from = new InetSocketAddress(packet.getAddress(), packet.getPort());
                try {
                    Envelope env = Envelope.parse(packet.getData(), packet.getLength());
                    handle(env, from);
                } catch (Envelope.MalformedPacketException e) {
                    System.out.println("! dropped malformed packet from " + from + " (" + e.getMessage() + ")");
                }
            } catch (Exception e) {
                System.out.println("receive error: " + e);
            }
        }
    }

    private void handle(Envelope env, InetSocketAddress from) {
        if (env.fromUuid.equals(uuid)) return;      // ignore our own packets
        peers.add(from);
        switch (env.type) {
            case ITEM -> System.out.println("<" + env.fromNick + "#" + env.fromUuid.substring(0, 8) + "> " + env.body);
            default -> System.out.println("(ignoring " + env.type + " - not implemented yet)");
        }
    }

    private void send(Envelope env, InetSocketAddress to) {
        sendRaw(env.toBytes(), to);
    }

    private void sendRaw(byte[] data, InetSocketAddress to) {
        try {
            socket.send(new DatagramPacket(data, data.length, to));
        } catch (Exception e) {
            System.out.println("send error: " + e);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("usage: java Node <port> <nickname> [peerHost:peerPort]");
            return;
        }
        int port = Integer.parseInt(args[0]);
        Node node = new Node(port, args[1]);

        if (args.length > 2) {
            String[] hp = args[2].split(":");
            node.peers.add(new InetSocketAddress(hp[0], Integer.parseInt(hp[1])));
        }

        Thread receiver = new Thread(node::receiveLoop);
        receiver.setDaemon(true);
        receiver.start();
        System.out.println("I am " + node.nick + "#" + node.uuid.substring(0, 8) + " on UDP port " + port);

        Scanner keyboard = new Scanner(System.in);
        while (keyboard.hasNextLine()) {
            String line = keyboard.nextLine();
            if (line.equals("/junk")) {
                byte[] junk = "this is not our protocol".getBytes(StandardCharsets.UTF_8);
                for (InetSocketAddress p : node.peers) node.sendRaw(junk, p);
                continue;
            }
            Envelope env = new Envelope(Envelope.Type.ITEM, node.uuid, node.nick, line);
            for (InetSocketAddress p : node.peers) node.send(env, p);
        }
    }
}