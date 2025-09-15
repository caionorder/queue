-- Inicialização do banco MySQL para o microserviço de filas

-- Criar banco se não existir
CREATE DATABASE IF NOT EXISTS queue_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE queue_db;

-- Tabela de histórico de tarefas
CREATE TABLE IF NOT EXISTS task_history (
    id INT AUTO_INCREMENT PRIMARY KEY,
    task_id VARCHAR(255) NOT NULL UNIQUE,
    task_type VARCHAR(100) NOT NULL,
    queue_name VARCHAR(100),
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    priority INT DEFAULT 0,
    payload JSON,
    result JSON,
    error_message TEXT,
    retry_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP NULL,
    completed_at TIMESTAMP NULL,
    INDEX idx_task_id (task_id),
    INDEX idx_status (status),
    INDEX idx_created_at (created_at),
    INDEX idx_task_type (task_type),
    INDEX idx_queue_status (queue_name, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Tabela para Dead Letter Queue
CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id INT AUTO_INCREMENT PRIMARY KEY,
    original_task_id VARCHAR(255),
    task_type VARCHAR(100),
    payload JSON,
    error_message TEXT,
    error_traceback TEXT,
    retry_count INT DEFAULT 0,
    max_retries INT DEFAULT 3,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_retry_at TIMESTAMP NULL,
    INDEX idx_original_task (original_task_id),
    INDEX idx_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Tabela de estatísticas
CREATE TABLE IF NOT EXISTS queue_stats (
    id INT AUTO_INCREMENT PRIMARY KEY,
    queue_name VARCHAR(100) NOT NULL,
    tasks_processed INT DEFAULT 0,
    tasks_failed INT DEFAULT 0,
    tasks_retried INT DEFAULT 0,
    avg_processing_time FLOAT,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    date_stat DATE NOT NULL,
    UNIQUE KEY unique_queue_date (queue_name, date_stat),
    INDEX idx_date (date_stat)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Tabela de configurações
CREATE TABLE IF NOT EXISTS queue_config (
    id INT AUTO_INCREMENT PRIMARY KEY,
    config_key VARCHAR(100) NOT NULL UNIQUE,
    config_value JSON,
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Inserir configurações padrão
INSERT INTO queue_config (config_key, config_value, description) VALUES
('rate_limits', '{"facebook": 100, "webhook": 500, "default": 200}', 'Rate limits por tipo de task'),
('retry_policy', '{"max_retries": 3, "backoff_factor": 2, "max_delay": 300}', 'Política de retry'),
('queue_priorities', '{"high_priority": 10, "normal": 5, "low": 1}', 'Prioridades das filas')
ON DUPLICATE KEY UPDATE config_value=VALUES(config_value);

-- Criar usuário para aplicação (se não estiver usando root)
-- GRANT ALL PRIVILEGES ON queue_db.* TO 'queue_user'@'%';
-- FLUSH PRIVILEGES;