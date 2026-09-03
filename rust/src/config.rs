use std::env;

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub host: String,
    pub port: u16,
    pub dbname: String,
    pub user: String,
    pub password: String,
    pub default_workers: usize,
    pub default_batch_size: usize,
    pub default_partitions: usize,
}

impl DatabaseConfig {
    pub fn conn_string(&self) -> String {
        format!(
            "host={} port={} user={} password={} dbname={}",
            self.host, self.port, self.user, self.password, self.dbname
        )
    }

    pub fn from_env() -> Self {
        // Try multiple candidate paths for .env
        let _ = dotenvy::from_path(".env");
        let _ = dotenvy::from_path("../.env");
        let _ = dotenvy::dotenv();

        let host = env::var("POSTGRES_HOST").unwrap_or_else(|_| "localhost".to_string());
        let port = env::var("POSTGRES_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(5432);
        let dbname = env::var("POSTGRES_DB").unwrap_or_else(|_| "invoicedb".to_string());
        let user = env::var("POSTGRES_USER").unwrap_or_else(|_| "postgres".to_string());
        let password = env::var("POSTGRES_PASSWORD").unwrap_or_else(|_| "postgres".to_string());
        let default_workers = env::var("DEFAULT_WORKERS")
            .ok()
            .and_then(|w| w.parse().ok())
            .unwrap_or_else(|| std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4));
        let default_batch_size = env::var("DEFAULT_BATCH_SIZE")
            .ok()
            .and_then(|b| b.parse().ok())
            .unwrap_or(25000);
        let default_partitions = env::var("DEFAULT_PARTITIONS")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(16);

        Self {
            host,
            port,
            dbname,
            user,
            password,
            default_workers,
            default_batch_size,
            default_partitions,
        }
    }
}
