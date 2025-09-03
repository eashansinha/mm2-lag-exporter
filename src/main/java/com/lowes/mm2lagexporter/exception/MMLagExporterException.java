package com.lowes.mm2lagexporter.exception;

import org.springframework.http.HttpStatus;

/**
 * Custom exception class for MM2 Lag Exporter application-specific errors.
 * 
 * This exception extends the standard Exception class and includes an HTTP status code
 * to enable proper REST API error responses. It is used for business logic errors
 * such as topic not found, missing lag data, or configuration issues.
 */
public class MMLagExporterException extends Exception {

    private final HttpStatus code;

    /**
     * Constructs a new MM2 lag exporter exception with the specified HTTP status code.
     *
     * @param code the HTTP status code to be returned in the error response
     */
    public MMLagExporterException(HttpStatus code) {
        super();
        this.code = code;
    }

    /**
     * Constructs a new MM2 lag exporter exception with the specified message, cause, and HTTP status code.
     *
     * @param message the detail message explaining the exception
     * @param cause the underlying cause of the exception
     * @param code the HTTP status code to be returned in the error response
     */
    public MMLagExporterException(String message, Throwable cause, HttpStatus code) {
        super(message, cause);
        this.code = code;
    }

    /**
     * Constructs a new MM2 lag exporter exception with the specified message and HTTP status code.
     *
     * @param message the detail message explaining the exception
     * @param code the HTTP status code to be returned in the error response
     */
    public MMLagExporterException(String message, HttpStatus code) {
        super(message);
        this.code = code;
    }

    /**
     * Constructs a new MM2 lag exporter exception with the specified cause and HTTP status code.
     *
     * @param cause the underlying cause of the exception
     * @param code the HTTP status code to be returned in the error response
     */
    public MMLagExporterException(Throwable cause, HttpStatus code) {
        super(cause);
        this.code = code;
    }

    /**
     * Retrieves the HTTP status code associated with this exception.
     *
     * @return the HTTP status code to be used in error responses
     */
    public HttpStatus getCode() {
        return this.code;
    }
}
