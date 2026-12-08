package com.study.messageconnect.observatory;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

@RestControllerAdvice
public class UpstreamErrors {
    @ExceptionHandler(RestClientResponseException.class)
    ProblemDetail downstreamStatus(RestClientResponseException failure) {
        var status = failure.getStatusCode();
        return ProblemDetail.forStatusAndDetail(status.is4xxClientError() ? status : HttpStatus.BAD_GATEWAY,
                "Domain service rejected the request (HTTP " + status.value() + ")");
    }

    @ExceptionHandler(RestClientException.class)
    ProblemDetail unavailable() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_GATEWAY, "Domain service unavailable");
    }
}
