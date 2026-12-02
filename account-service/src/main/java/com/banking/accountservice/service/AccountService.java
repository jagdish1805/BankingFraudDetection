package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.exception.AccountException;
import com.banking.accountservice.exception.AccountNotFoundException;
import com.banking.accountservice.repository.AccountRepository;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.security.SecureRandom;

@RequiredArgsConstructor
@Service
@Slf4j
public class AccountService {

    private final AccountRepository accountRepository;
    private static SecureRandom secureRandom = new SecureRandom();

    /**
     * Create Account : Creates a new account for the given request
     * @param request
     * @return
     */
    public AccountResponse createAccount(CreateAccountRequest request) {
        log.info("Creating account for: {}", request.getEmail());
        if(accountRepository.existsByEmail(request.getEmail())){
            throw new RuntimeException("Account with email " + request.getEmail() + " already exists.");
        }

        Account account = new Account();
        account.setEmail(request.getEmail());
        account.setAccountType(request.getAccountType());
        account.setAccountHolderName(request.getAccountHolderName());
        account.setPhone(request.getPhone());
        account.setBalance(request.getInitialDeposit());
        account.setStatus(AccountStatus.ACTIVE);
        account.setAccountNumber(generateAccountNumber());
        account.setDailyTransactionLimit(
                request.getAccountType() == AccountType.SAVINGS ? new BigDecimal(100000) : new BigDecimal(500000)
        );
        Account savedAccount = accountRepository.save(account);
        log.info("Account Created: {}", savedAccount.getAccountNumber());
        return mapToResponse(savedAccount);
    }

    /**
     * get Account by Account Number
     * @param accountNumber
     * @return
     */
    public AccountResponse getAccount(String accountNumber) {
        log.info("Getting account for: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account Not Found for given Account Number: " + accountNumber));
        return mapToResponse(account);
    }

    /**
     * Get Balance by Account Number
     * @param accountNumber
     * @return
     */
    public BigDecimal getBalance(String accountNumber) {
        log.info("Getting balance for: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account Not Found for given Account Number: " + accountNumber));
        return account.getBalance();
    }

    /**
     * Block account - called by fraud detection service via kafka
     * @param accountNumber
     * @return
     */
    public void blockAccount(String accountNumber){
        log.info("Blocking account for: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account Not Found for given Account Number: " + accountNumber));
        account.setStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.info("Account Blocked {}", accountNumber);
    }

    /**
     * Deduct balance from sender account
     * called by transaction service via kafka
     * @param accountNumber
     * @param amount
     */
    @Transactional(rollbackFor = AccountException.class)
    public void deductBalance(String accountNumber, BigDecimal amount) throws AccountException {

            validateDeductBalanceRequest(accountNumber,amount);
                log.info("Deducting balance for: {} amount: {}", accountNumber, amount);
                Account account = accountRepository.findByAccountNumberForUpdate(accountNumber)
                        .orElseThrow(() -> new AccountNotFoundException("Account Not Found for given Account Number: " + accountNumber));
                if (account.getStatus() != AccountStatus.ACTIVE) {
                    throw new AccountException("Account is not active: " + accountNumber);
                }
                if (account.getBalance().compareTo(amount) < 0) {
                    throw new AccountException("Insufficient Balance in account: " + accountNumber);
                }
                account.setBalance(account.getBalance().subtract(amount));
                accountRepository.save(account);
                log.info("Balance Deducted for: {} new balance: {}", accountNumber, account.getBalance());
    }

    /**
     * credit Balance
     * called by transaction service via kafka
     * @param accountNumber
     * @param amount
     */
    public void creditBalance(String accountNumber,BigDecimal amount){
        log.info("Credit balance for: {} amount: {}", accountNumber, amount);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account Not Found for given Account Number: " + accountNumber));
        if(account.getStatus() != AccountStatus.ACTIVE){
            throw new RuntimeException("Account is not active: " + accountNumber);
        }
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Credit balance for: {} new balance: {}", accountNumber, account.getBalance());
    }

    /**
     * Generate Unique 12 digit Account Number
     * @return
     */
    private String generateAccountNumber(){
        String accountNumber;
        do{
            long number = secureRandom.nextLong(1_000_000_000_000L);

            accountNumber=String.format("%012d",number);

        }while(accountRepository.existsByAccountNumber(accountNumber));

        return accountNumber;
    }

    private AccountResponse mapToResponse(Account account){
        AccountResponse accountResponse = new AccountResponse();
        accountResponse.setId(account.getId());
        accountResponse.setEmail(account.getEmail());
        accountResponse.setAccountNumber(account.getAccountNumber());
        accountResponse.setAccountHolderName(account.getAccountHolderName());
        accountResponse.setPhone(account.getPhone());
        accountResponse.setBalance(account.getBalance());
        accountResponse.setAccountType(account.getAccountType());
        accountResponse.setDailyTransactionLimit(account.getDailyTransactionLimit());
        accountResponse.setCreatedAt(account.getCreatedAt());
        accountResponse.setStatus(account.getStatus());
        return accountResponse;
    }

    private void validateDeductBalanceRequest(String accountNumber, BigDecimal amount) throws AccountException {
        if(accountNumber==null ||accountNumber.isEmpty() || accountNumber.isBlank()){
            throw new AccountException("Account Number cannot be Null");
        }
        if(amount==null || amount.compareTo(BigDecimal.ZERO) <= 0)
        {
            throw new AccountException("Amount must  be greater than zero"+amount);
        }
    }
}
