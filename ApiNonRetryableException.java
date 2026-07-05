package com.sbi.exception;

/** Terminal failure (business rejection, 4xx, malformed response) - never retry, go straight to exception folder. */
public class ApiNonRetryableException extends Exception {
    public ApiNonRetryableException(String message) { super(message); }
    public ApiNonRetryableException(String message, Throwable cause) { super(message, cause); }
}
