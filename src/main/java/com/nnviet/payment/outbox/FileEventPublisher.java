package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Writes one event per line to a file. The torture suite reads it back and dedups by eventId.
 */
public class FileEventPublisher implements EventPublisher {

    private final Path path;

    public FileEventPublisher(String path) {
        this.path = Path.of(path);
        try {
            if (this.path.getParent() != null) {
                Files.createDirectories(this.path.getParent());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot create event sink directory", e);
        }
    }

    @Override
    public synchronized void publish(OutboxEvent event) throws IOException {
        Files.writeString(path, Json.write(event.toJson()) + "\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
}
