package com.banking.frauddetectionservice.service;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;

    private static  KafkaTemplate<String,Object> kafkaTemplate;

    private static RedisTemplate<String,Object> redisTemplate;

    @Value("${fraud.max-transaction-per-minute}")
    private int maxTransactionPerMinute;

    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

    private static final String VERIFICATION_REQUIRED_TOPIC="verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC="fraud.check.clean";

    public void checkTransaction(Map<String,Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        //fetch the real balance from account service
        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);
        log.info("checking transaction: {} account: {} amount: {} balance {} ", transactionId, accountNumber, amount, senderBalance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalance);

        if (result.isFraud()) {
            log.info("Transaction {} flagged as fraud for account {} amount {} balance {}", transactionId, accountNumber, amount, senderBalance);
            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.getReason());

            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);
        } else {
            //transaction is clean
            log.info("transaction is clean");

            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("accountNumber", accountNumber);
            transactionCleanEvent.put("amount", amount);
            transactionCleanEvent.put("reason", null);
            transactionCleanEvent.put("isFraud", false);
            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);

        }
    }

        private FraudCheckResult performFraudChecks(String accountNumber,
                                                    BigDecimal amount,
                                                    BigDecimal senderBalance
                                                    ){
            if(isVelocityExceeded(accountNumber))
            {
                return new FraudCheckResult(true,"Too Many Transactions in 60 seconds " +
                        "- velocity limit exceeded");
            }
            if(isAmountSuspicous(accountNumber,amount))
            {
                return new FraudCheckResult(true,"Unusual transaction amount " +
                        "- exceed 3x your average");
            }

            if(senderBalance.compareTo(BigDecimal.ZERO) < 0 && isBalanceCheckFailed(senderBalance,amount))
            {
                return new FraudCheckResult(true,"transaction exceed 90% of account balance");
            }
            return new FraudCheckResult(false,null);
        }

        private boolean isVelocityExceeded(String accountNumber) {
            String key = "fraud.velocity." + accountNumber;
            Long count = redisTemplate.opsForValue().increment(key, 1);
            if (count != null && count == 1) {
                redisTemplate.expire(key, 60, java.util.concurrent.TimeUnit.SECONDS);
            }
            log.info("Velocity check - account: {} count : {}/{}", accountNumber, count, maxTransactionPerMinute);

            return count != null && count > maxTransactionPerMinute;
        }

        private boolean isAmountSuspicous(String accountNumber,BigDecimal amount){
            String avgkey="fraud.avg.amount."+accountNumber;

            String avgStr = (String) redisTemplate.opsForValue().get(avgkey);

            if(avgStr == null){
                redisTemplate.opsForValue().set(avgkey,amount.toString());
                return false;
            }

            BigDecimal avgAmount=new BigDecimal(avgStr);
            BigDecimal threshold=avgAmount.multiply(BigDecimal.valueOf(suspiciousAmountMultiplier));

            //update running average
            BigDecimal newAvg=avgAmount.add(amount).divide(BigDecimal.valueOf(2),2, RoundingMode.HALF_UP);
            redisTemplate.opsForValue().set(avgkey, newAvg.toString());

            log.info("Amount check - amount: {} threshold: {} suspicious: {}",
                    amount,threshold,amount.compareTo(threshold)>0);

            return amount.compareTo(threshold)>0;
        }

        private boolean isBalanceCheckFailed(BigDecimal senderBalance,BigDecimal amount){
            BigDecimal maxAllowed = senderBalance.multiply(
                    BigDecimal.valueOf(maxBalancePercentage));

            log.info("Balance check - amount: {} maxAllowed: {} suspcious: {}",
                    amount,maxAllowed,amount.compareTo(maxAllowed)>0);

            return amount.compareTo(maxAllowed)>0;
        }






    }

