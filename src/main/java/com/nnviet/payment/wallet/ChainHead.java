package com.nnviet.payment.wallet;

/**
 * Head of a wallet's hash chain as stored on its row: position and newest link hash.
 * Only the ledger computes and advances it; trustworthy only when read under the row lock.
 */
public record ChainHead(long seq, String hash) {
}
