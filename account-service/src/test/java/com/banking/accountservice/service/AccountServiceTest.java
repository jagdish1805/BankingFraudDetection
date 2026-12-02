package com.banking.accountservice.service;

import com.banking.accountservice.entity.Account;
import com.banking.accountservice.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.junit.jupiter.SpringExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.when;

@ExtendWith(SpringExtension.class)
@SpringBootTest
@RequiredArgsConstructor(onConstructor_ = {@Autowired})
class AccountServiceTest {

    @Mock
    private final AccountRepository accountRepository;

    @Test
    void deductBalance() {
        String accountNumber="102939949291";
        accountRepository.findByAccountNumberForUpdate(accountNumber);



    }
}