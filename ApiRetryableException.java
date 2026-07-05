package com.sbi.exception;

/** Transient failure (timeout, 5xx, connection reset) - safe to retry. */
public class ApiRetryableException extends Exception {
    public ApiRetryableException(String message) { super(message); }
    public ApiRetryableException(String message, Throwable cause) { super(message, cause); }
}
