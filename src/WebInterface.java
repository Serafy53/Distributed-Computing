import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * External interface: lets things OUTSIDE the chat network read and post messages over HTTP.
 * (This is for external services only - nodes still talk to each other purely over our own UDP protocol.)
 *
 *   GET  /            web page showing the chat, with a box to post (refreshes every 3s)
 *   GET  /messages    plain-text history, one message per line (easy for scripts)
 *   POST /post        body "name=...&text=..." - posts into the chat through this node
 *
 * Example from any machine:  curl -d "name=bot&text=hello" http://<node-ip>:8080/post
 */
public final class WebInterface {

    private final Node node;
    private final HttpServer server;

    public WebInterface(Node node, int port) throws IOException {
        this.node = node;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", this::page);
        server.createContext("/messages", this::messages);
        server.createContext("/post", this::post);
        server.start();
    }

    public void stop() { server.stop(0); }

    // ---------------------------------------------------------------- handlers

    private void page(HttpExchange ex) throws IOException {
        if (!ex.getRequestURI().getPath().equals("/")) { reply(ex, 404, "text/plain", "not found"); return; }
        StringBuilder rows = new StringBuilder();
        for (ChatItem i : visibleItems()) {
            rows.append("<div class='m'><b>").append(esc(i.authorNick)).append("</b> ")
                    .append(esc(describe(i))).append(" <small>L=").append(i.lamport).append("</small></div>\n");
        }
        String html = """
                <!DOCTYPE html><html><head><meta charset="utf-8"><title>P2P chat - %s</title>
                <meta http-equiv="refresh" content="3">
                <style>body{font-family:sans-serif;max-width:720px;margin:2em auto}
                .m{padding:4px 0;border-bottom:1px solid #eee} small{color:#999}
                input{padding:6px} #t{width:60%%}</style></head><body>
                <h2>P2P chat via node %s (network '%s')</h2>
                <form method="post" action="/post">
                  <input name="name" placeholder="your name" size="10">
                  <input id="t" name="text" placeholder="message" autofocus>
                  <button>Send</button>
                </form>
                %s
                </body></html>""".formatted(esc(node.nick), esc(node.nick), esc(node.network), rows);
        reply(ex, 200, "text/html; charset=utf-8", html);
    }

    private void messages(HttpExchange ex) throws IOException {
        StringBuilder sb = new StringBuilder();
        for (ChatItem i : visibleItems()) sb.append("<").append(i.authorNick).append("> ").append(describe(i)).append('\n');
        reply(ex, 200, "text/plain; charset=utf-8", sb.toString());
    }

    private void post(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equalsIgnoreCase("POST")) { reply(ex, 405, "text/plain", "use POST"); return; }
        String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String name = "", text = "";
        for (String pair : body.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length != 2) continue;
            String v = URLDecoder.decode(kv[1], StandardCharsets.UTF_8);
            if (kv[0].equals("name")) name = v;
            if (kv[0].equals("text")) text = v;
        }
        text = text.trim();
        if (text.isEmpty() || text.length() > 2000) { reply(ex, 400, "text/plain", "text must be 1-2000 characters"); return; }
        String who = name.isBlank() ? "web" : Envelope.sanitize(name);
        node.post("[via web, " + who + "] " + text);
        // browsers go back to the page; scripts just get "ok"
        String accept = ex.getRequestHeaders().getFirst("Accept");
        if (accept != null && accept.contains("text/html")) {
            ex.getResponseHeaders().add("Location", "/");
            ex.sendResponseHeaders(303, -1);
            ex.close();
        } else {
            reply(ex, 200, "text/plain", "ok\n");
        }
    }

    // ---------------------------------------------------------------- helpers

    private List<ChatItem> visibleItems() {
        return node.store.orderedItems().stream().filter(i -> i.kind != ChatItem.Kind.CHUNK).toList();
    }

    private static String describe(ChatItem i) {
        if (i.kind == ChatItem.Kind.FILE) {
            String[] f = i.text.split("\\|");
            return "shared file '" + (f.length > 0 ? f[0] : "?") + "'";
        }
        return i.text;
    }

    /** Escape HTML so a message like <script> is shown as text, not run in the browser. */
    private static String esc(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }

    private static void reply(HttpExchange ex, int code, String type, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", type);
        ex.sendResponseHeaders(code, b.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(b); }
    }
}
