package com.lowes.mm2lagexporter.exception;

import com.lowes.mm2lagexporter.model.ErrorResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Global exception handler for the MM2 Lag Exporter application.
 * 
 * This class provides centralized exception handling for all REST endpoints,
 * ensuring consistent error response formatting and proper logging of exceptions.
 * It handles both generic exceptions and application-specific MM2 lag exporter exceptions.
 */
@ControllerAdvice
@Slf4j
public class CustomExceptionHandler extends ResponseEntityExceptionHandler {

    /**
     * Handles generic exceptions that are not specifically caught by other handlers.
     * 
     * This method provides a fallback for any unexpected exceptions, ensuring that
     * all errors result in a properly formatted HTTP response rather than exposing
     * internal error details to clients.
     *
     * @param ex the generic exception that occurred
     * @return ResponseEntity containing error details with HTTP 500 status
     */
    @ExceptionHandler(value = {Exception.class})
    public ResponseEntity<Object> handleException(Exception ex) {
        log.error("Exception with Exporter-api: {}", ex.getMessage(), ex);
        return new ResponseEntity<>(new ErrorResponse(ex.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR.value()), HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Handles application-specific MM2 lag exporter exceptions.
     * 
     * This method processes custom exceptions that carry specific HTTP status codes
     * and error messages related to MM2 lag monitoring operations, such as topic
     * not found errors or missing lag data scenarios.
     *
     * @param ex the MM2 lag exporter specific exception
     * @return ResponseEntity containing error details with the exception's HTTP status code
     */
    @ExceptionHandler(value = {MMLagExporterException.class})
    public ResponseEntity<Object> handleMMLagExporterException(MMLagExporterException ex) {
        log.error("MMLagExporterException with Exporter-api: {}", ex.getMessage(), ex);
        return new ResponseEntity<>(new ErrorResponse(ex.getMessage(), ex.getCode().value()), ex.getCode());
    }
}
