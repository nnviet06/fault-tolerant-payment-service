package com.nnviet.payment.testsupport;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * A Redis server whose answers the test picks: a function from command name to raw reply,
 * where null means it never answers. Connecting always works.
 */
public final class FakeRedis implements AutoCloseable {

    public static final Function<String, String> HUNG = command -> null;
    public static final String MISS = "_\r\n";
    public static final String OK = "+OK\r\n";

    /** Names of the commands received, without the ones that open a connection. */
    public final List<String> received = new CopyOnWriteArrayList<>();

    private final List<Socket> clients = new CopyOnWriteArrayList<>();
    private final ServerSocket server;
    private final Function<String, String> answer;

    /** Port 0 picks a free one. */
    public FakeRedis(int port, Function<String, String> answer) throws IOException {
        this.server = new ServerSocket(port, 50, InetAddress.getByName("127.0.0.1"));
        this.answer = answer;
        daemon(this::accept);
    }

    public static String text(String value) {
        return "$" + value.getBytes(StandardCharsets.UTF_8).length + "\r\n" + value + "\r\n";
    }

    public int port() {
        return server.getLocalPort();
    }

    public String uri() {
        return "redis://127.0.0.1:" + port();
    }

    private void accept() {
        try {
            while (true) {
                Socket client = server.accept();
                clients.add(client);
                daemon(() -> serve(client));
            }
        } catch (IOException closed) {
            // the test is over
        }
    }

    private void serve(Socket client) {
        try (client) {
            InputStream in = new BufferedInputStream(client.getInputStream());
            while (true) {
                String command = readCommand(in);
                String reply;
                if (command.equals("HELLO")) {
                    reply = "%2\r\n+server\r\n+redis\r\n+version\r\n+7.4.0\r\n";
                } else if (command.equals("CLIENT")) {
                    reply = OK;
                } else {
                    received.add(command);
                    reply = answer.apply(command);
                }
                if (reply != null) {
                    client.getOutputStream().write(reply.getBytes(StandardCharsets.UTF_8));
                }
            }
        } catch (IOException closed) {
            // either side hung up
        }
    }

    /** Reads one command with its arguments and returns its name. */
    private static String readCommand(InputStream in) throws IOException {
        int parts = Integer.parseInt(readLine(in).substring(1));
        String name = null;
        for (int i = 0; i < parts; i++) {
            int length = Integer.parseInt(readLine(in).substring(1));
            String part = new String(in.readNBytes(length), StandardCharsets.UTF_8);
            in.skipNBytes(2);
            name = name == null ? part : name;
        }
        return name;
    }

    private static String readLine(InputStream in) throws IOException {
        StringBuilder line = new StringBuilder();
        int c;
        while ((c = in.read()) != '\r') {
            if (c < 0) {
                throw new IOException("closed");
            }
            line.append((char) c);
        }
        in.read();
        return line.toString();
    }

    private static void daemon(Runnable task) {
        Thread thread = new Thread(task, "fake-redis");
        thread.setDaemon(true);
        thread.start();
    }

    /** Also drops the open connections, like a Redis that died. */
    @Override
    public void close() throws IOException {
        server.close();
        for (Socket client : clients) {
            client.close();
        }
    }
}
