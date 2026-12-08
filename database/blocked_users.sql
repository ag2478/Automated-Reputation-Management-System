-- ARMS threat response: users blocked by database/threat_monitor.py
CREATE TABLE IF NOT EXISTS reputation_app.blocked_users (
  username VARCHAR(100) PRIMARY KEY,
  reason VARCHAR(255),
  blocked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  blocked_until DATETIME NOT NULL
) ENGINE=InnoDB;
GRANT SELECT, INSERT, UPDATE ON reputation_app.blocked_users TO 'monitor'@'localhost';
