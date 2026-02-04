-- ======================================================
-- FRAUD DETECTION DATABASE INITIALIZATION
-- ======================================================

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ======================================================
-- TABLE: fraud_alerts (Transactions frauduleuses détectées)
-- ======================================================
CREATE TABLE IF NOT EXISTS fraud_alerts (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(100) UNIQUE NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    merchant VARCHAR(100),
    country VARCHAR(10),
    user_home_country VARCHAR(10),
    transaction_timestamp TIMESTAMP NOT NULL,
    fraud_score DECIMAL(5, 4) NOT NULL,
    is_fraud BOOLEAN NOT NULL DEFAULT FALSE,
    amount_last_5min DECIMAL(10, 2) DEFAULT 0,
    transactions_last_hour INT DEFAULT 0,
    country_mismatch BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index pour performance
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_user_id ON fraud_alerts(user_id);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_timestamp ON fraud_alerts(transaction_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_fraud_score ON fraud_alerts(fraud_score DESC);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_is_fraud ON fraud_alerts(is_fraud);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_country ON fraud_alerts(country);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_created_at ON fraud_alerts(created_at DESC);

-- ======================================================
-- TABLE: users (Données de référence utilisateurs)
-- ======================================================
CREATE TABLE IF NOT EXISTS users (
    user_id VARCHAR(50) PRIMARY KEY,
    home_country VARCHAR(10) NOT NULL,
    account_age_days INT NOT NULL DEFAULT 0,
    average_transaction_amount DECIMAL(10, 2) DEFAULT 0,
    total_transactions INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index
CREATE INDEX IF NOT EXISTS idx_users_country ON users(home_country);

-- ======================================================
-- TABLE: fraud_stats (Statistiques agrégées)
-- ======================================================
CREATE TABLE IF NOT EXISTS fraud_stats (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    total_transactions BIGINT NOT NULL DEFAULT 0,
    fraud_detected INT NOT NULL DEFAULT 0,
    fraud_percentage DECIMAL(5, 2) DEFAULT 0,
    avg_fraud_score DECIMAL(5, 4) DEFAULT 0,
    total_amount DECIMAL(12, 2) DEFAULT 0,
    fraud_amount DECIMAL(12, 2) DEFAULT 0
);

-- Index
CREATE INDEX IF NOT EXISTS idx_fraud_stats_timestamp ON fraud_stats(timestamp DESC);

-- ======================================================
-- VIEWS: Vues pour le dashboard
-- ======================================================

-- Vue: Résumé des fraudes par heure
CREATE OR REPLACE VIEW fraud_summary AS
SELECT 
    DATE_TRUNC('hour', transaction_timestamp) as hour,
    COUNT(*) as total_transactions,
    SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as fraud_count,
    ROUND(AVG(fraud_score)::numeric, 4) as avg_fraud_score,
    ROUND(SUM(amount)::numeric, 2) as total_amount,
    ROUND(SUM(CASE WHEN is_fraud THEN amount ELSE 0 END)::numeric, 2) as fraud_amount,
    ROUND((SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END)::numeric / COUNT(*)::numeric * 100), 2) as fraud_rate
FROM fraud_alerts
GROUP BY DATE_TRUNC('hour', transaction_timestamp)
ORDER BY hour DESC;

-- Vue: Top pays avec fraudes
CREATE OR REPLACE VIEW fraud_by_country AS
SELECT 
    country,
    COUNT(*) as total_transactions,
    SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as fraud_count,
    ROUND(AVG(fraud_score)::numeric, 4) as avg_fraud_score,
    ROUND(SUM(amount)::numeric, 2) as total_amount
FROM fraud_alerts
GROUP BY country
ORDER BY fraud_count DESC;

-- Vue: Top utilisateurs suspects
CREATE OR REPLACE VIEW suspicious_users AS
SELECT 
    user_id,
    COUNT(*) as total_transactions,
    SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as fraud_count,
    ROUND(AVG(fraud_score)::numeric, 4) as avg_fraud_score,
    ROUND(SUM(amount)::numeric, 2) as total_amount,
    MAX(transaction_timestamp) as last_transaction
FROM fraud_alerts
GROUP BY user_id
HAVING SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) > 0
ORDER BY fraud_count DESC;

-- ======================================================
-- SAMPLE DATA: Données de test
-- ======================================================

-- Insérer des utilisateurs de test
INSERT INTO users (user_id, home_country, account_age_days, average_transaction_amount, total_transactions) VALUES
('USER_1001', 'US', 365, 150.00, 120),
('USER_1002', 'UK', 180, 200.00, 85),
('USER_1003', 'FR', 90, 100.00, 45),
('USER_1004', 'DE', 730, 300.00, 250),
('USER_1005', 'CA', 45, 80.00, 30),
('USER_1006', 'ES', 200, 175.00, 95),
('USER_1007', 'IT', 540, 220.00, 180),
('USER_1008', 'NL', 120, 130.00, 60),
('USER_1009', 'BE', 300, 190.00, 110),
('USER_1010', 'CH', 600, 350.00, 200)
ON CONFLICT (user_id) DO NOTHING;

-- Insérer quelques transactions de test
INSERT INTO fraud_alerts (
    transaction_id, user_id, amount, merchant, country, 
    user_home_country, transaction_timestamp, fraud_score, 
    is_fraud, amount_last_5min, transactions_last_hour, country_mismatch
) VALUES
(uuid_generate_v4()::text, 'USER_1001', 2500.00, 'Unknown Merchant', 'RU', 'US', NOW() - INTERVAL '2 hours', 0.95, TRUE, 2500.00, 1, TRUE),
(uuid_generate_v4()::text, 'USER_1002', 150.00, 'Amazon', 'UK', 'UK', NOW() - INTERVAL '1 hour', 0.15, FALSE, 150.00, 1, FALSE),
(uuid_generate_v4()::text, 'USER_1003', 3200.00, 'Luxury Store', 'CN', 'FR', NOW() - INTERVAL '30 minutes', 0.92, TRUE, 3200.00, 2, TRUE),
(uuid_generate_v4()::text, 'USER_1004', 85.00, 'Starbucks', 'DE', 'DE', NOW() - INTERVAL '15 minutes', 0.08, FALSE, 85.00, 1, FALSE),
(uuid_generate_v4()::text, 'USER_1005', 1800.00, 'Electronics Shop', 'BR', 'CA', NOW() - INTERVAL '5 minutes', 0.88, TRUE, 1800.00, 1, TRUE)
ON CONFLICT (transaction_id) DO NOTHING;

-- ======================================================
-- FUNCTIONS: Fonctions utiles
-- ======================================================

-- Fonction pour nettoyer les anciennes données (> 30 jours)
CREATE OR REPLACE FUNCTION cleanup_old_data()
RETURNS void AS $$
BEGIN
    DELETE FROM fraud_alerts WHERE transaction_timestamp < NOW() - INTERVAL '30 days';
    DELETE FROM fraud_stats WHERE timestamp < NOW() - INTERVAL '30 days';
END;
$$ LANGUAGE plpgsql;

-- Fonction pour calculer les stats horaires
CREATE OR REPLACE FUNCTION calculate_hourly_stats()
RETURNS void AS $$
BEGIN
    INSERT INTO fraud_stats (
        timestamp,
        total_transactions,
        fraud_detected,
        fraud_percentage,
        avg_fraud_score,
        total_amount,
        fraud_amount
    )
    SELECT 
        DATE_TRUNC('hour', NOW()),
        COUNT(*),
        SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END),
        ROUND((SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END)::numeric / COUNT(*)::numeric * 100), 2),
        ROUND(AVG(fraud_score)::numeric, 4),
        ROUND(SUM(amount)::numeric, 2),
        ROUND(SUM(CASE WHEN is_fraud THEN amount ELSE 0 END)::numeric, 2)
    FROM fraud_alerts
    WHERE transaction_timestamp >= DATE_TRUNC('hour', NOW()) - INTERVAL '1 hour'
      AND transaction_timestamp < DATE_TRUNC('hour', NOW());
END;
$$ LANGUAGE plpgsql;

-- ======================================================
-- GRANTS: Permissions
-- ======================================================
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO frauduser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO frauduser;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO frauduser;

-- ======================================================
-- CONFIRMATION
-- ======================================================
DO $$
BEGIN
    RAISE NOTICE '========================================';
    RAISE NOTICE 'DATABASE INITIALIZED SUCCESSFULLY!';
    RAISE NOTICE '========================================';
    RAISE NOTICE 'Tables created:';
    RAISE NOTICE '  - fraud_alerts';
    RAISE NOTICE '  - users';
    RAISE NOTICE '  - fraud_stats';
    RAISE NOTICE 'Views created:';
    RAISE NOTICE '  - fraud_summary';
    RAISE NOTICE '  - fraud_by_country';
    RAISE NOTICE '  - suspicious_users';
    RAISE NOTICE 'Sample data inserted: 10 users, 5 transactions';
    RAISE NOTICE '========================================';
END $$;