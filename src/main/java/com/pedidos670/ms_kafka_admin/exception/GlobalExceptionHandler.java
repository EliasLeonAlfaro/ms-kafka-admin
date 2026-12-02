package com.pedidos670.ms_kafka_admin.exception;

import com.pedidos670.ms_kafka_admin.dto.ApiErrorResponse;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolationException;

import lombok.extern.slf4j.Slf4j;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleValidation(

            MethodArgumentNotValidException exception,
            HttpServletRequest request

    ) {

        Map<String, String> detalles =
                new LinkedHashMap<>();

        exception.getBindingResult()
                .getFieldErrors()
                .forEach(error ->
                        detalles.put(
                                error.getField(),
                                error.getDefaultMessage()
                        )
                );

        return construirRespuesta(
                HttpStatus.BAD_REQUEST,
                "Solicitud invalida",
                request,
                detalles
        );
    }

    @ExceptionHandler({
            IllegalArgumentException.class,
            ConstraintViolationException.class
    })
    public ResponseEntity<ApiErrorResponse> handleBadRequest(

            Exception exception,
            HttpServletRequest request

    ) {

        return construirRespuesta(
                HttpStatus.BAD_REQUEST,
                exception.getMessage(),
                request,
                Map.of()
        );
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiErrorResponse> handleInvalidJson(

            HttpMessageNotReadableException exception,
            HttpServletRequest request

    ) {

        return construirRespuesta(
                HttpStatus.BAD_REQUEST,
                "El cuerpo JSON de la solicitud es invalido",
                request,
                Map.of()
        );
    }

    @ExceptionHandler(KafkaResourceNotFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleNotFound(

            KafkaResourceNotFoundException exception,
            HttpServletRequest request

    ) {

        return construirRespuesta(
                HttpStatus.NOT_FOUND,
                exception.getMessage(),
                request,
                Map.of()
        );
    }

    @ExceptionHandler(KafkaConflictException.class)
    public ResponseEntity<ApiErrorResponse> handleConflict(

            KafkaConflictException exception,
            HttpServletRequest request

    ) {

        return construirRespuesta(
                HttpStatus.CONFLICT,
                exception.getMessage(),
                request,
                Map.of()
        );
    }

    @ExceptionHandler(KafkaOperationException.class)
    public ResponseEntity<ApiErrorResponse> handleKafkaError(

            KafkaOperationException exception,
            HttpServletRequest request

    ) {

        log.error(
                "Error ejecutando operacion administrativa Kafka",
                exception
        );

        return construirRespuesta(
                HttpStatus.BAD_GATEWAY,
                exception.getMessage(),
                request,
                Map.of()
        );
    }

    private ResponseEntity<ApiErrorResponse> construirRespuesta(

            HttpStatus status,

            String message,

            HttpServletRequest request,

            Map<String, String> details

    ) {

        ApiErrorResponse response =
                new ApiErrorResponse(
                        Instant.now(),
                        status.value(),
                        status.getReasonPhrase(),
                        message,
                        request.getRequestURI(),
                        details
                );

        return ResponseEntity
                .status(status)
                .body(response);
    }
}