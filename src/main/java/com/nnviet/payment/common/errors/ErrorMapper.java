package com.nnviet.payment.common.errors;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.web.Web;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.ErrorResponse;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.async.AsyncRequestNotUsableException;
import org.springframework.web.servlet.NoHandlerFoundException;

/**
 * Turns failures into responses: a DomainException keeps its status and code, anything unexpected
 * is 500. Details of a 500 go to the log, not the client.
 */
@RestControllerAdvice
public class ErrorMapper {

    private static final Logger log = LoggerFactory.getLogger(ErrorMapper.class);

    /** The 404 page of 1.x, kept so the API stays the same. */
    @ExceptionHandler(NoHandlerFoundException.class)
    ResponseEntity<String> unknownPath() {
        return ResponseEntity.status(404)
                .contentType(MediaType.parseMediaType("text/html; charset=utf-8"))
                .body("<html><body><h1>Resource not found</h1></body></html>");
    }

    /** No body, as in 1.x. */
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<String> wrongMethod(HttpRequestMethodNotSupportedException failure) {
        return ResponseEntity.status(405).headers(failure.getHeaders()).build();
    }

    /** The client hung up, so there is nobody to answer. */
    @ExceptionHandler(AsyncRequestNotUsableException.class)
    void clientGone(HttpServletRequest request, HttpServletResponse response) {
        log.warn("client left before the answer to {} {}", request.getMethod(),
                request.getRequestURI());
    }

    @ExceptionHandler(Throwable.class)
    ResponseEntity<String> handle(Throwable failure, HttpServletRequest request) {
        DomainException domain = unwrap(failure);
        if (domain != null) {
            return respond(domain.httpStatus(), domain.code(), domain.getMessage());
        }
        if (failure instanceof ErrorResponse known) {
            // refused before the business code, e.g. 413
            int status = known.getStatusCode().value();
            return respond(status, "HTTP_" + status, "request failed with status " + status);
        }
        log.error("unhandled failure on {} {}", request.getMethod(), request.getRequestURI(),
                failure);
        return respond(500, "INTERNAL_ERROR", "unexpected server error");
    }

    private static DomainException unwrap(Throwable t) {
        if (t instanceof DomainException de) {
            return de;
        }
        return t.getCause() instanceof DomainException de ? de : null;
    }

    private static ResponseEntity<String> respond(int status, String code, String message) {
        return Web.json(status, Json.object()
                .set("error", Json.object().put("code", code).put("message", message)));
    }
}
