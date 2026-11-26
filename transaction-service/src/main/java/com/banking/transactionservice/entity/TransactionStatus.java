package com.banking.transactionservice.entity;

/**
 * Transaction LifeCycle flow
 *
 * PENDING -> PROCESSING -> COMPLETED (clean transaction)
 * PENDING -> PROCESSING -> PENDING_VERIFICATION (Suspicious Detected)
 *                             -> COMPLETED (verified)
 *                             -> FlAGGED (SAGA REFUND)
 *                        -> FAILED
 *                        -> FLAGGED
 */
public enum TransactionStatus {

    PENDING,
    PROCESSING,
    COMPLETED,
    PENDING_VERIFICATION,
    FAILED,
    FLAGGED

}
