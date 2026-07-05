package com.sbi.exception;

/** All retry attempts for an API call were exhausted without success. */
public class RetriesExhaustedException extends Exception {
    public RetriesExhaustedException(String message) { super(message); }
}
