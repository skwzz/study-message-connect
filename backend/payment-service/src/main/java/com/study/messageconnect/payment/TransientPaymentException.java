package com.study.messageconnect.payment;

public class TransientPaymentException extends RuntimeException {
    public TransientPaymentException() {
        super("Simulated payment gateway timeout");
    }
}
