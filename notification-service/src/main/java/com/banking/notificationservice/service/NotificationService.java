package com.banking.notificationservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class NotificationService {



    @KafkaListener(topics = "transaction.otp.generated",groupId = "notification-group")
    public void consumeOtpGenerated(Map<String,Object> payload){
        log.info("Consuming Notification");

        try {

            String transactionId = (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String amount = (String) payload.get("amount").toString();
            String reason = (String) payload.get("reason");
            String otp = (String) payload.get("otp");

            sendAlert(accountNumber,"TRANSACTION_VERIFICATION_REQUIRED",String.format("Suspicious activity detected on your account. " +
                    "Reason: %s"
                     +"A Transaction of %s is pending verification"
                     + "Your Otp is: %s. Valid for 5 minutes " +
                       "If This Wasn't you - ignore this message"));

        }catch (Exception e)
        {
            log.error("Error Sending OTP Notification",e.getMessage());
        }

    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
        @Payload Map<String,Object> payload) {
        try{
            String senderAccount=(String) payload.get("senderAccountNumber");
            String receiverAccount=(String) payload.get("receiverAccountNumber");
            String amount = payload.get("amount").toString();

            //DEBIT ALERT
            sendAlert(
              senderAccount,
              "DEBIT ALERT",
              String.format(
                      "%s debited from account %s",
                      amount,senderAccount
              ));

            //CREDIT ALERT
            sendAlert(
                    receiverAccount,
                    "CREDIT ALERT",
                    String.format(
                            "%s credited from account %s",
                            amount,receiverAccount
                    ));


        }catch (Exception e)
        {
            log.error("Error Sending Transaction Notification: {}",e.getMessage());
        }

    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String,Object> payload){
        try{
            String accountNumber=(String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            sendAlert(
                    accountNumber,
                    "SUSPCIOUS ACTIVITY DETECTED",
                    String.format(
                            "Your account %s has been blocked"+
                            "Reason: %s."+
                            "please contact your bank immediately.",
                            accountNumber,reason
                    ));
        } catch (Exception e) {
            log.error("Error Sending fraud alert: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(Map<String,Object> payload) {
        try{
            String senderAccount=(String) payload.get("senderAccountNumber");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");

            sendAlert(
                    senderAccount,
                    "REFUND PROCESSED",
                    String.format("" +
                            "Your transaction of %s was cancelled. " +
                            "Reason: %s"+
                            "%s has been refunded to account %s.",
                            amount,reason,amount,senderAccount)
            );
        }catch (Exception e)
        {
            log.error("Error Sending refund notification: {}",e.getMessage());
        }
    }
    @KafkaListener(topics="payment.completed")
    public void consumePaymentCompleted(Map<String,Object> payload) {
        try{
            String accountNumber=(String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();

            sendAlert(
                    accountNumber,
                    "PAYMENT SUCCESSFUL",
                    String.format(
                            "Payment of %s completed." +
                                    "razorpay ID : %s",
                            amount,payload.get("razorpayPaymentId")
                    ));

        } catch (Exception e) {
            log.error("Error Sending Payment Notification: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(Map<String,Object> payload) {
        try{
            String accountNumber=(String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();

            sendAlert(
                    accountNumber,
                    "PAYMENT FAILED",
                    String.format("" +
                            "Your Payment of %s could not be processed. " +
                            "Please Try again or contact support.",
                            amount)
            );


        }catch (Exception e)
        {
            log.error("Error Sending Payment failure Notification: {}",e.getMessage());
        }
    }

    private void sendAlert(String accountNumber,String subject,String message){
         log.info("---------------------------------------");
         log.info("Sending Alert Notification");
         log.info("Account Number: "+accountNumber);
         log.info("Subject : "+subject);
         log.info("Message : "+message);
         log.info("--------------------------------------");
    }
}
