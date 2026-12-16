package com.devicemon.metric.exception;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
public class IngestionUnavailableException extends RuntimeException {
    public IngestionUnavailableException(Throwable cause) {
        super("Metric log temporarily unavailable, retry with back-off", cause);
    }
}
