package com.banking.transactionservice.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestParam;

import java.math.BigDecimal;

@FeignClient(name="account-service", url="${account.service.url}")
public interface AccountServiceClient {

    /**
     * FEIGN CLIENT to deduct balance from sender account
     * called by transaction service via kafka
     * This method needs to be present in Account service Controller on given path
     * @param accountNumber
     * @param amount
     * @return
     */
    @PutMapping("/api/v1/accounts/{accountNumber}/deduct")
    String deductBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount
            );
    @PostMapping("/api/v1/accounts/{accountNumber}/credit")
    String creditBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount
    );

}
