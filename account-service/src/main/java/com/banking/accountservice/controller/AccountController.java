package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.exception.AccountException;
import com.banking.accountservice.exception.AccountNotFoundException;
import com.banking.accountservice.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

     @PostMapping
     public ResponseEntity<AccountResponse> createAccount(
             @Valid @RequestBody CreateAccountRequest createAccountRequest) {

         return ResponseEntity.status(HttpStatus.CREATED).body(accountService.createAccount(createAccountRequest));
     }

     @GetMapping("/{accountNumber}")
     public ResponseEntity<AccountResponse> getAccount(
             @PathVariable String accountNumber)
     {
         return ResponseEntity.ok(accountService.getAccount(accountNumber));

     }

    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(
            @PathVariable String accountNumber)
    {
        return ResponseEntity.ok(accountService.getBalance(accountNumber));

    }

    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<String> blockAccount(
            @PathVariable String accountNumber){
        accountService.blockAccount(accountNumber);
        return ResponseEntity.ok("Account Blocked Successfully");
    }

    /**
     * SAGA Step 1: deduct balance
     * called by Transaction Server when transfer is initiated
     */
    @PutMapping("/{accountNumber}/deduct")
    public ResponseEntity<String> deductBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount){
        try {
            accountService.deductBalance(accountNumber, amount);
            return ResponseEntity.ok("Balance Deducted Successfully");
        }
        catch (AccountException e)
        {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
        }
        catch (AccountNotFoundException e)
        {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
        }
    }


    /**
     * SAGA Step 4: Compensating transaction endpoint
     * Called BY TRANSACTION SERVICE in Two SCENARIOS
     * 1. Fraud Detected -> Refund Sender(undo Step 1)
     * 2. Transaction Completed -> credit Receiver
     */

    @PutMapping("/{accountNumber}/credit")
    public ResponseEntity<String> creditBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount){
         accountService.creditBalance(accountNumber,amount);
          return ResponseEntity.ok("Balance CREDITED Successfully");
    }




}
