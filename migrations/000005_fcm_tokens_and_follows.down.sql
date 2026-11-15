DROP TABLE IF EXISTS follows;
ALTER TABLE fcm_tokens
    DROP CONSTRAINT IF EXISTS fcm_tokens_token_length,
    DROP CONSTRAINT IF EXISTS fcm_tokens_user_id_fkey;
