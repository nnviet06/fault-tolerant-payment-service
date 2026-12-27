-- Database of the v1.0.0 jar after the requests in recorded.json; never edit by hand.
SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

CREATE TABLE public.holds (
    id uuid NOT NULL,
    wallet_id uuid NOT NULL,
    amount bigint NOT NULL,
    status text NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    settled_at timestamp with time zone,
    CONSTRAINT holds_amount_positive CHECK ((amount > 0)),
    CONSTRAINT holds_status_valid CHECK ((status = ANY (ARRAY['ACTIVE'::text, 'COMMITTED'::text, 'ROLLED_BACK'::text, 'EXPIRED'::text])))
);

CREATE TABLE public.idempotency_keys (
    idem_key text NOT NULL,
    request_hash text NOT NULL,
    response_status integer,
    response_body jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.ledger_entries (
    seq bigint NOT NULL,
    entry_type text NOT NULL,
    debit_wallet_id uuid,
    debit_wallet_seq bigint,
    debit_prev_hash text,
    credit_wallet_id uuid,
    credit_wallet_seq bigint,
    credit_prev_hash text,
    amount bigint NOT NULL,
    hold_id uuid,
    idempotency_key text,
    created_at_ms bigint NOT NULL,
    entry_hash text NOT NULL,
    CONSTRAINT ledger_amount_positive CHECK ((amount > 0)),
    CONSTRAINT ledger_credit_side_complete CHECK ((((credit_wallet_id IS NULL) = (credit_wallet_seq IS NULL)) AND ((credit_wallet_id IS NULL) = (credit_prev_hash IS NULL)))),
    CONSTRAINT ledger_debit_side_complete CHECK ((((debit_wallet_id IS NULL) = (debit_wallet_seq IS NULL)) AND ((debit_wallet_id IS NULL) = (debit_prev_hash IS NULL)))),
    CONSTRAINT ledger_has_a_side CHECK (((debit_wallet_id IS NOT NULL) OR (credit_wallet_id IS NOT NULL))),
    CONSTRAINT ledger_sides_distinct CHECK ((debit_wallet_id IS DISTINCT FROM credit_wallet_id)),
    CONSTRAINT ledger_type_valid CHECK ((entry_type = ANY (ARRAY['DEPOSIT'::text, 'WITHDRAWAL'::text, 'TRANSFER'::text, 'HOLD_COMMIT'::text])))
);

ALTER TABLE public.ledger_entries ALTER COLUMN seq ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.ledger_entries_seq_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE public.outbox (
    id bigint NOT NULL,
    event_id uuid NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    published_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    lease_until timestamp with time zone,
    lease_token uuid,
    failures integer DEFAULT 0 NOT NULL,
    dead_at timestamp with time zone
);

CREATE SEQUENCE public.outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.outbox_id_seq OWNED BY public.outbox.id;

CREATE TABLE public.wallets (
    id uuid NOT NULL,
    owner_name text NOT NULL,
    balance bigint DEFAULT 0 NOT NULL,
    held_amount bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    chain_seq bigint DEFAULT 0 NOT NULL,
    chain_head text DEFAULT repeat('0'::text, 64) NOT NULL,
    CONSTRAINT wallets_balance_non_negative CHECK ((balance >= 0)),
    CONSTRAINT wallets_held_non_negative CHECK ((held_amount >= 0)),
    CONSTRAINT wallets_held_within_balance CHECK ((balance >= held_amount))
);

ALTER TABLE ONLY public.outbox ALTER COLUMN id SET DEFAULT nextval('public.outbox_id_seq'::regclass);

INSERT INTO public.holds VALUES ('158dd95d-ccc1-4a73-959d-41f01dcae567', '37e71e68-0811-4e4b-ba37-277deab0bf41', 700, 'ACTIVE', '2026-12-27 15:45:53.328461+00', '2026-12-27 15:45:52.328461+00', NULL);
INSERT INTO public.holds VALUES ('ff00f5e1-401d-4dbd-8636-67e9941fa61a', '37e71e68-0811-4e4b-ba37-277deab0bf41', 3000, 'COMMITTED', '2026-12-27 15:55:52.271741+00', '2026-12-27 15:45:52.271741+00', '2026-12-27 15:45:52.363392+00');
INSERT INTO public.holds VALUES ('5f9a0749-a434-4948-912a-9fcc6cadd87c', '37e71e68-0811-4e4b-ba37-277deab0bf41', 400, 'ROLLED_BACK', '2026-12-27 15:55:52.315254+00', '2026-12-27 15:45:52.315254+00', '2026-12-27 15:45:52.382136+00');

INSERT INTO public.idempotency_keys VALUES ('v1-deposit-1', 'ee6fe001e35e6fdedc4b26118a485bcb6877ed6b7fb9fa178e5431b062cdb054', 201, '{"entry": {"seq": 1, "amount": 100000, "entryHash": "47deeafa6555141e777ea6435a9f8c1ce353d88e7b3631a7413a38d9769704e5", "entryType": "DEPOSIT", "createdAtMs": 1798386352068, "creditPrevHash": "0000000000000000000000000000000000000000000000000000000000000000", "creditWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "idempotencyKey": "v1-deposit-1", "creditWalletSeq": 1}, "balanceAfter": 100000}', '2026-12-27 15:45:52.059664+00');
INSERT INTO public.idempotency_keys VALUES ('v1-deposit-above-2^53', '627044ae39e61100c014fe5cd12f37ab8074b6d9d591d5eccd691282e08735d5', 201, '{"entry": {"seq": 2, "amount": 9007199254740993, "entryHash": "e48a6c458d4ad74508a620246b0f0b4859a84a3e0fe4925fcfbb529611ad8537", "entryType": "DEPOSIT", "createdAtMs": 1798386352149, "creditPrevHash": "0000000000000000000000000000000000000000000000000000000000000000", "creditWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "idempotencyKey": "v1-deposit-above-2^53", "creditWalletSeq": 1}, "balanceAfter": 9007199254740993}', '2026-12-27 15:45:52.148508+00');
INSERT INTO public.idempotency_keys VALUES ('v1-withdraw "a/b"', '6bdad079b15e44586f92e2cc7fa4c181a7f8fea2c87891b4565460bbc3282ea7', 201, '{"entry": {"seq": 3, "amount": 2500, "entryHash": "4239e37c98a8e20db43ae6107b9f847faae1dc425e0f596d702681f5cf9b06dc", "entryType": "WITHDRAWAL", "createdAtMs": 1798386352177, "debitPrevHash": "47deeafa6555141e777ea6435a9f8c1ce353d88e7b3631a7413a38d9769704e5", "debitWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "debitWalletSeq": 2, "idempotencyKey": "v1-withdraw \"a/b\""}, "balanceAfter": 97500}', '2026-12-27 15:45:52.176842+00');
INSERT INTO public.idempotency_keys VALUES ('v1-transfer-1', '7ab80880a1b9a85b8f4835c78bc80f50d05773d8a54e017964a1e8478a6782d3', 201, '{"entry": {"seq": 4, "amount": 1200, "entryHash": "a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7", "entryType": "TRANSFER", "createdAtMs": 1798386352210, "debitPrevHash": "4239e37c98a8e20db43ae6107b9f847faae1dc425e0f596d702681f5cf9b06dc", "debitWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "creditPrevHash": "e48a6c458d4ad74508a620246b0f0b4859a84a3e0fe4925fcfbb529611ad8537", "creditWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "debitWalletSeq": 3, "idempotencyKey": "v1-transfer-1", "creditWalletSeq": 2}}', '2026-12-27 15:45:52.208604+00');
INSERT INTO public.idempotency_keys VALUES ('v1-transfer-2', '0dcddc68e4e351bfbed00c653dec42a179d1d96b038acfb4e6b2ee5dae7cdde8', 201, '{"entry": {"seq": 5, "amount": 5000000000, "entryHash": "43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1", "entryType": "TRANSFER", "createdAtMs": 1798386352237, "debitPrevHash": "a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7", "debitWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "creditPrevHash": "a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7", "creditWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "debitWalletSeq": 3, "idempotencyKey": "v1-transfer-2", "creditWalletSeq": 4}}', '2026-12-27 15:45:52.236025+00');
INSERT INTO public.idempotency_keys VALUES ('v1-hold-committed', '005e50209a5866327b8357e2231c171874ee9fb33325d41779f064d0e9b6bfd9', 201, '{"hold": {"id": "ff00f5e1-401d-4dbd-8636-67e9941fa61a", "amount": 3000, "status": "ACTIVE", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "expiresAt": "2026-12-27T15:55:52.271741Z"}}', '2026-12-27 15:45:52.271741+00');
INSERT INTO public.idempotency_keys VALUES ('v1-hold-rolled-back', '658a4c3b0bf950d2a7d46590ab985301d4cd7886bc06f6efaa22db1795f37e2c', 201, '{"hold": {"id": "5f9a0749-a434-4948-912a-9fcc6cadd87c", "amount": 400, "status": "ACTIVE", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "expiresAt": "2026-12-27T15:55:52.315254Z"}}', '2026-12-27 15:45:52.315254+00');
INSERT INTO public.idempotency_keys VALUES ('v1-hold-active', 'f15880d2bbdf062ea9d3d537c636b6f2572f351e9a2a0b666bd8f13f3a38e9d8', 201, '{"hold": {"id": "158dd95d-ccc1-4a73-959d-41f01dcae567", "amount": 700, "status": "ACTIVE", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "expiresAt": "2026-12-27T15:45:53.328461Z"}}', '2026-12-27 15:45:52.328461+00');
INSERT INTO public.idempotency_keys VALUES ('v1-commit', 'f1ee2979610f50ee6e79a23b348d1bd9ff2cf450a1454508b3d26d12a5e834f4', 200, '{"entry": {"seq": 6, "amount": 3000, "holdId": "ff00f5e1-401d-4dbd-8636-67e9941fa61a", "entryHash": "0bbb20fc6815effca3326ad1458f16e516cc17d4f100d5a7bf46c5e17e72fa2d", "entryType": "HOLD_COMMIT", "createdAtMs": 1798386352368, "debitPrevHash": "43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1", "debitWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "creditPrevHash": "43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1", "creditWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "debitWalletSeq": 5, "idempotencyKey": "v1-commit", "creditWalletSeq": 4}, "holdId": "ff00f5e1-401d-4dbd-8636-67e9941fa61a"}', '2026-12-27 15:45:52.363392+00');
INSERT INTO public.idempotency_keys VALUES ('v1-rollback', '630374ecef14ee381f6da33e9590f4d660b63c9ec86afe9c232a2812ccd845c0', 200, '{"holdId": "5f9a0749-a434-4948-912a-9fcc6cadd87c", "status": "ROLLED_BACK"}', '2026-12-27 15:45:52.382136+00');

INSERT INTO public.ledger_entries OVERRIDING SYSTEM VALUE VALUES (1, 'DEPOSIT', NULL, NULL, NULL, '37e71e68-0811-4e4b-ba37-277deab0bf41', 1, '0000000000000000000000000000000000000000000000000000000000000000', 100000, NULL, 'v1-deposit-1', 1798386352068, '47deeafa6555141e777ea6435a9f8c1ce353d88e7b3631a7413a38d9769704e5');
INSERT INTO public.ledger_entries OVERRIDING SYSTEM VALUE VALUES (2, 'DEPOSIT', NULL, NULL, NULL, '1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915', 1, '0000000000000000000000000000000000000000000000000000000000000000', 9007199254740993, NULL, 'v1-deposit-above-2^53', 1798386352149, 'e48a6c458d4ad74508a620246b0f0b4859a84a3e0fe4925fcfbb529611ad8537');
INSERT INTO public.ledger_entries OVERRIDING SYSTEM VALUE VALUES (3, 'WITHDRAWAL', '37e71e68-0811-4e4b-ba37-277deab0bf41', 2, '47deeafa6555141e777ea6435a9f8c1ce353d88e7b3631a7413a38d9769704e5', NULL, NULL, NULL, 2500, NULL, 'v1-withdraw "a/b"', 1798386352177, '4239e37c98a8e20db43ae6107b9f847faae1dc425e0f596d702681f5cf9b06dc');
INSERT INTO public.ledger_entries OVERRIDING SYSTEM VALUE VALUES (4, 'TRANSFER', '37e71e68-0811-4e4b-ba37-277deab0bf41', 3, '4239e37c98a8e20db43ae6107b9f847faae1dc425e0f596d702681f5cf9b06dc', '1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915', 2, 'e48a6c458d4ad74508a620246b0f0b4859a84a3e0fe4925fcfbb529611ad8537', 1200, NULL, 'v1-transfer-1', 1798386352210, 'a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7');
INSERT INTO public.ledger_entries OVERRIDING SYSTEM VALUE VALUES (5, 'TRANSFER', '1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915', 3, 'a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7', '37e71e68-0811-4e4b-ba37-277deab0bf41', 4, 'a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7', 5000000000, NULL, 'v1-transfer-2', 1798386352237, '43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1');
INSERT INTO public.ledger_entries OVERRIDING SYSTEM VALUE VALUES (6, 'HOLD_COMMIT', '37e71e68-0811-4e4b-ba37-277deab0bf41', 5, '43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1', '1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915', 4, '43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1', 3000, 'ff00f5e1-401d-4dbd-8636-67e9941fa61a', 'v1-commit', 1798386352368, '0bbb20fc6815effca3326ad1458f16e516cc17d4f100d5a7bf46c5e17e72fa2d');

INSERT INTO public.outbox VALUES (1, '62526caf-605a-4050-8abe-7789b3544948', 'deposit.recorded', '{"seq": 1, "amount": 100000, "entryHash": "47deeafa6555141e777ea6435a9f8c1ce353d88e7b3631a7413a38d9769704e5", "entryType": "DEPOSIT", "createdAtMs": 1798386352068, "creditPrevHash": "0000000000000000000000000000000000000000000000000000000000000000", "creditWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "idempotencyKey": "v1-deposit-1", "creditWalletSeq": 1}', '2026-12-27 15:45:52.059664+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (2, '72ae906d-612e-4362-ac0d-083e7dac1f83', 'deposit.recorded', '{"seq": 2, "amount": 9007199254740993, "entryHash": "e48a6c458d4ad74508a620246b0f0b4859a84a3e0fe4925fcfbb529611ad8537", "entryType": "DEPOSIT", "createdAtMs": 1798386352149, "creditPrevHash": "0000000000000000000000000000000000000000000000000000000000000000", "creditWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "idempotencyKey": "v1-deposit-above-2^53", "creditWalletSeq": 1}', '2026-12-27 15:45:52.148508+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (3, '805cb689-d365-4a01-9a14-e904e73a5024', 'withdrawal.recorded', '{"seq": 3, "amount": 2500, "entryHash": "4239e37c98a8e20db43ae6107b9f847faae1dc425e0f596d702681f5cf9b06dc", "entryType": "WITHDRAWAL", "createdAtMs": 1798386352177, "debitPrevHash": "47deeafa6555141e777ea6435a9f8c1ce353d88e7b3631a7413a38d9769704e5", "debitWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "debitWalletSeq": 2, "idempotencyKey": "v1-withdraw \"a/b\""}', '2026-12-27 15:45:52.176842+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (4, '75d04499-8cae-4b38-9ef9-41fb48f867be', 'transfer.recorded', '{"seq": 4, "amount": 1200, "entryHash": "a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7", "entryType": "TRANSFER", "createdAtMs": 1798386352210, "debitPrevHash": "4239e37c98a8e20db43ae6107b9f847faae1dc425e0f596d702681f5cf9b06dc", "debitWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "creditPrevHash": "e48a6c458d4ad74508a620246b0f0b4859a84a3e0fe4925fcfbb529611ad8537", "creditWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "debitWalletSeq": 3, "idempotencyKey": "v1-transfer-1", "creditWalletSeq": 2}', '2026-12-27 15:45:52.208604+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (5, '3676b34a-8442-4c9c-9e01-b39d4b703510', 'transfer.recorded', '{"seq": 5, "amount": 5000000000, "entryHash": "43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1", "entryType": "TRANSFER", "createdAtMs": 1798386352237, "debitPrevHash": "a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7", "debitWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "creditPrevHash": "a27b4f2d4fb2c25a70ae5befbd1b49bf9310d66a9032228150d3fcf55339cae7", "creditWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "debitWalletSeq": 3, "idempotencyKey": "v1-transfer-2", "creditWalletSeq": 4}', '2026-12-27 15:45:52.236025+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (6, 'b14ee291-353a-4359-9572-0e9a009b674b', 'hold.created', '{"id": "ff00f5e1-401d-4dbd-8636-67e9941fa61a", "amount": 3000, "status": "ACTIVE", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "expiresAt": "2026-12-27T15:55:52.271741Z"}', '2026-12-27 15:45:52.271741+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (7, '8af2dee6-46ab-4ed4-bcc0-2c9e844082a3', 'hold.created', '{"id": "5f9a0749-a434-4948-912a-9fcc6cadd87c", "amount": 400, "status": "ACTIVE", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "expiresAt": "2026-12-27T15:55:52.315254Z"}', '2026-12-27 15:45:52.315254+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (8, '156dd02c-8f84-4512-94a8-6888575eb13d', 'hold.created', '{"id": "158dd95d-ccc1-4a73-959d-41f01dcae567", "amount": 700, "status": "ACTIVE", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "expiresAt": "2026-12-27T15:45:53.328461Z"}', '2026-12-27 15:45:52.328461+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (9, 'e2af5cab-71c3-4eeb-8cc4-7e42fac8bb53', 'hold.committed', '{"seq": 6, "amount": 3000, "holdId": "ff00f5e1-401d-4dbd-8636-67e9941fa61a", "entryHash": "0bbb20fc6815effca3326ad1458f16e516cc17d4f100d5a7bf46c5e17e72fa2d", "entryType": "HOLD_COMMIT", "createdAtMs": 1798386352368, "debitPrevHash": "43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1", "debitWalletId": "37e71e68-0811-4e4b-ba37-277deab0bf41", "creditPrevHash": "43baf5b1430e6f75536fd4ee53c3cabe7c70de56ba39b4d605b0e63e1a7fd9b1", "creditWalletId": "1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915", "debitWalletSeq": 5, "idempotencyKey": "v1-commit", "creditWalletSeq": 4}', '2026-12-27 15:45:52.363392+00', NULL, 0, NULL, NULL, 0, NULL);
INSERT INTO public.outbox VALUES (10, 'bdf5ca1f-87b9-4b29-9e9c-7ce6ebd73e34', 'hold.rolled_back', '{"amount": 400, "holdId": "5f9a0749-a434-4948-912a-9fcc6cadd87c", "walletId": "37e71e68-0811-4e4b-ba37-277deab0bf41"}', '2026-12-27 15:45:52.382136+00', NULL, 0, NULL, NULL, 0, NULL);

INSERT INTO public.wallets VALUES ('984f18e8-d6d4-49da-86d4-d36ea611a6ba', 'never used', 0, 0, '2026-12-27 15:45:52.036781+00', 0, '0000000000000000000000000000000000000000000000000000000000000000');
INSERT INTO public.wallets VALUES ('1f4cad7f-1ee2-456a-a6ee-bac8b1a7c915', 'bob', 9007194254745193, 0, '2026-12-27 15:45:52.027542+00', 4, '0bbb20fc6815effca3326ad1458f16e516cc17d4f100d5a7bf46c5e17e72fa2d');
INSERT INTO public.wallets VALUES ('37e71e68-0811-4e4b-ba37-277deab0bf41', 'Bảo "A/B" Đặng 😀', 5000093300, 700, '2026-12-27 15:45:52.01031+00', 5, '0bbb20fc6815effca3326ad1458f16e516cc17d4f100d5a7bf46c5e17e72fa2d');

SELECT pg_catalog.setval('public.ledger_entries_seq_seq', 6, true);

SELECT pg_catalog.setval('public.outbox_id_seq', 10, true);

ALTER TABLE ONLY public.holds
    ADD CONSTRAINT holds_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (idem_key);

ALTER TABLE ONLY public.ledger_entries
    ADD CONSTRAINT ledger_entries_idempotency_key_key UNIQUE (idempotency_key);

ALTER TABLE ONLY public.ledger_entries
    ADD CONSTRAINT ledger_entries_pkey PRIMARY KEY (seq);

ALTER TABLE ONLY public.outbox
    ADD CONSTRAINT outbox_event_id_key UNIQUE (event_id);

ALTER TABLE ONLY public.outbox
    ADD CONSTRAINT outbox_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.wallets
    ADD CONSTRAINT wallets_pkey PRIMARY KEY (id);

CREATE INDEX holds_active_expiry_idx ON public.holds USING btree (expires_at) WHERE (status = 'ACTIVE'::text);

CREATE UNIQUE INDEX ledger_credit_chain_idx ON public.ledger_entries USING btree (credit_wallet_id, credit_wallet_seq);

CREATE UNIQUE INDEX ledger_debit_chain_idx ON public.ledger_entries USING btree (debit_wallet_id, debit_wallet_seq);

CREATE INDEX outbox_pending_idx ON public.outbox USING btree (id) WHERE (published_at IS NULL);

ALTER TABLE ONLY public.holds
    ADD CONSTRAINT holds_wallet_id_fkey FOREIGN KEY (wallet_id) REFERENCES public.wallets(id);

ALTER TABLE ONLY public.ledger_entries
    ADD CONSTRAINT ledger_entries_credit_wallet_id_fkey FOREIGN KEY (credit_wallet_id) REFERENCES public.wallets(id);

ALTER TABLE ONLY public.ledger_entries
    ADD CONSTRAINT ledger_entries_debit_wallet_id_fkey FOREIGN KEY (debit_wallet_id) REFERENCES public.wallets(id);

ALTER TABLE ONLY public.ledger_entries
    ADD CONSTRAINT ledger_entries_hold_id_fkey FOREIGN KEY (hold_id) REFERENCES public.holds(id);
