package com.nnviet.payment.outbox;

/**
 * Thrown by a publisher when the event itself cannot be sent, so retrying cannot help.
 * Only this failure counts toward setting the event aside; the relay retries every other one.
 */
public class PermanentPublishException extends RuntimeException {

    public PermanentPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
