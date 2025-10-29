use clap::Parser;
use chrono::{DateTime, Local, Utc, Duration as ChronoDuration};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::sleep;
use bb8::Pool;
use bb8_postgres::PostgresConnectionManager;
use tokio_postgres::NoTls;
use serde::Deserialize;

#[derive(Parser, Debug)]
#[command(name = "rfping")]
#[command(about = "A Rust-based ping tool with fping-style output, disconnection tracking, and notifications")]
struct Args {
    /// File containing IP addresses to ping
    #[arg(short, long)]
    file: String,

    /// Ping interval in milliseconds
    #[arg(short, long, default_value_t = 10000)]
    interval: u64,

    /// Concurrent ping count (number of simultaneous pings)
    #[arg(short = 'c', long, default_value_t = 10)]
    concurrent: usize,

    /// Packet size in bytes (simulated for TCP)
    #[arg(short, long, default_value_t = 12)]
    packet_size: usize,

    /// Timeout in milliseconds
    #[arg(short, long, default_value_t = 150)]
    timeout: u64,

    /// Port to connect to (for TCP ping)
    #[arg(short = 'P', long, default_value_t = 80)]
    port: u16,

    /// Config file path
    #[arg(short = 'C', long, default_value = "config.toml")]
    config: String,
}

#[derive(Debug, Clone, Deserialize)]
struct DatabaseConfig {
    host: String,
    port: u16,
    username: String,
    password: String,
    database: String,
    max_connections: u32,
}

#[derive(Debug, Clone, Deserialize)]
struct WechatEnterpriseConfig {
    client_id: String,
    client_secret: String,
    agent_id: String,
    agent_app_secret: String,
}

#[derive(Debug, Clone, Deserialize)]
struct NotificationConfig {
    recipients: Vec<String>,
    offline_threshold_minutes: u32,
}

#[derive(Debug, Clone, Deserialize)]
struct AppConfig {
    database: DatabaseConfig,
    wechat_enterprise: WechatEnterpriseConfig,
    notification: NotificationConfig,
}

#[derive(Debug, Clone)]
struct PingStats {
    ip: String,
    seq: u32,
    packet_size: usize,
    successes: u32,
    failures: u32,
    total_latency: f64,
    min_latency: Option<f64>,
    max_latency: f64,
    last_latency: Option<f64>,
    is_connected: bool,
    last_status_change: DateTime<Local>,
    disconnection_periods: Vec<(DateTime<Local>, DateTime<Local>)>,
    last_notification_time: Option<DateTime<Local>>,
    notification_sent: bool,
    // 新增字段：通知级别
    notification_level: u32, // 0=无通知, 1=首次离线, 2=持续离线, 3=严重离线
    // 新增字段：累计离线时长（用于重启后恢复）
    cumulative_offline_duration: ChronoDuration,
}

impl PingStats {
    fn new(ip: String, packet_size: usize) -> Self {
        Self {
            ip,
            seq: 0,
            packet_size,
            successes: 0,
            failures: 0,
            total_latency: 0.0,
            min_latency: None,
            max_latency: 0.0,
            last_latency: None,
            is_connected: false,
            last_status_change: Local::now(),
            disconnection_periods: Vec::new(),
            last_notification_time: None,
            notification_sent: false,
            notification_level: 0,
            cumulative_offline_duration: ChronoDuration::zero(),
        }
    }

    // 从数据库行加载状态
    fn from_db_row(
        ip: String,
        packet_size: usize,
        status: &str,
        last_status_change: DateTime<Local>,
        notification_level: u32,
        cumulative_offline_seconds: i64,
    ) -> Self {
        let is_connected = status == "online";
        let cumulative_offline_duration = ChronoDuration::seconds(cumulative_offline_seconds);

        Self {
            ip,
            seq: 0, // 这些统计信息每次重新开始
            packet_size,
            successes: 0,
            failures: 0,
            total_latency: 0.0,
            min_latency: None,
            max_latency: 0.0,
            last_latency: None,
            is_connected,
            last_status_change,
            disconnection_periods: Vec::new(),
            last_notification_time: None,
            notification_sent: false,
            notification_level,
            cumulative_offline_duration,
        }
    }

    fn record_success(&mut self, latency_ms: f64, pool: Option<&Pool<PostgresConnectionManager<NoTls>>>) {
        self.seq += 1;
        self.successes += 1;
        self.total_latency += latency_ms;

        self.min_latency = match self.min_latency {
            Some(current_min) => Some(current_min.min(latency_ms)),
            None => Some(latency_ms),
        };

        self.max_latency = self.max_latency.max(latency_ms);
        self.last_latency = Some(latency_ms);

        self.update_status(true, pool);
    }

    fn record_failure(&mut self, pool: Option<&Pool<PostgresConnectionManager<NoTls>>>) {
        self.seq += 1;
        self.failures += 1;
        self.last_latency = None;

        self.update_status(false, pool);
    }

    fn update_status(&mut self, connected: bool, pool: Option<&Pool<PostgresConnectionManager<NoTls>>>) {
        let now = Local::now();

        if self.is_connected != connected {
            if !connected {
                // 从连接变为断开
                self.last_status_change = now;
                self.notification_sent = false;
                self.notification_level = 0; // 重置通知级别
            } else {
                // 从断开变为连接 - 立即写入离线时间段
                if !self.is_connected {
                    let duration = now.signed_duration_since(self.last_status_change);
                    if duration.num_seconds() > 0 {
                        self.disconnection_periods.push((self.last_status_change, now));
                        // 更新累计离线时长
                        self.cumulative_offline_duration = self.cumulative_offline_duration + duration;

                        // 立即写入数据库
                        if let Some(pool_ref) = pool {
                            let ip = self.ip.clone();
                            let start_time = self.last_status_change;
                            let end_time = now;
                            let pool_clone = pool_ref.clone();

                            tokio::spawn(async move {
                                if let Err(e) = log_offline_period(&pool_clone, &ip, start_time, end_time).await {
                                    eprintln!("Failed to log offline period for {}: {}", ip, e);
                                } else {
                                    println!("Real-time logged offline period for {}: {}s", ip, duration.num_seconds());
                                }
                            });
                        }
                    }
                }
            }
            self.is_connected = connected;
        }
    }

    // 计算当前离线时长（考虑累计时长）
    fn current_offline_duration(&self) -> ChronoDuration {
        if self.is_connected {
            ChronoDuration::zero()
        } else {
            let current_duration = Local::now().signed_duration_since(self.last_status_change);
            self.cumulative_offline_duration + current_duration
        }
    }

    // 检查是否需要发送通知（多级通知机制）
    fn should_send_notification(&self, threshold_minutes: u32) -> Option<u32> {
        if self.is_connected {
            // 如果之前有离线通知，现在上线了，发送恢复通知
            if self.notification_level > 0 {
                return Some(0); // 0 表示上线通知
            }
            return None;
        }

        let total_offline_duration = self.current_offline_duration();
        let total_minutes = total_offline_duration.num_minutes();

        // 多级通知机制
        if total_minutes >= (threshold_minutes * 12) as i64 && self.notification_level < 3 {
            // 三级通知：严重离线（12倍阈值）
            Some(3)
        } else if total_minutes >= (threshold_minutes * 6) as i64 && self.notification_level < 2 {
            // 二级通知：持续离线（6倍阈值）
            Some(2)
        } else if total_minutes >= threshold_minutes as i64 && self.notification_level < 1 {
            // 一级通知：首次离线
            Some(1)
        } else {
            None
        }
    }

    fn finalize(&mut self) {
        let now = Local::now();
        if !self.is_connected {
            let duration = now.signed_duration_since(self.last_status_change);
            if duration.num_seconds() > 0 {
                self.disconnection_periods.push((self.last_status_change, now));
                self.cumulative_offline_duration = self.cumulative_offline_duration + duration;
            }
        }
    }

    fn avg_latency(&self) -> f64 {
        if self.successes > 0 {
            self.total_latency / self.successes as f64
        } else {
            0.0
        }
    }

    fn loss_rate(&self) -> f64 {
        let total = self.successes + self.failures;
        if total > 0 {
            (self.failures as f64 / total as f64) * 100.0
        } else {
            0.0
        }
    }

    fn format_output(&self) -> String {
        let seq_display = if self.seq > 99999 {
            self.seq % 100000
        } else {
            self.seq
        };

        if let Some(latency) = self.last_latency {
            format!("{} : [{:5}], {:3} bytes, {:.2} ms ({:.1} avg, {:.0}% loss)",
                    self.ip,
                    seq_display,
                    self.packet_size,
                    latency,
                    self.avg_latency(),
                    self.loss_rate()
            )
        } else {
            format!("{} : [{:5}], timed out ({:.1} avg, {:.0}% loss)",
                    self.ip,
                    seq_display,
                    self.avg_latency(),
                    self.loss_rate()
            )
        }
    }

    fn format_summary(&self) -> String {
        let total_sent = self.successes + self.failures;
        let loss_percent = self.loss_rate();

        if self.successes > 0 {
            let min_lat = self.min_latency.unwrap_or(0.0);
            format!("{} : xmt/rcv/%loss = {}/{}/{:.0}%, min/avg/max = {:.2}/{:.1}/{:.1}",
                    self.ip,
                    total_sent,
                    self.successes,
                    loss_percent,
                    min_lat,
                    self.avg_latency(),
                    self.max_latency
            )
        } else {
            format!("{} : xmt/rcv/%loss = {}/{}/{:.0}%",
                    self.ip,
                    total_sent,
                    self.successes,
                    loss_percent
            )
        }
    }

    fn should_send_offline_notification(&self, threshold_minutes: u32) -> bool {
        if self.is_connected {
            return false;
        }

        let offline_duration = Local::now().signed_duration_since(self.last_status_change);
        let threshold_duration = chrono::Duration::minutes(threshold_minutes as i64);

        offline_duration >= threshold_duration && !self.notification_sent
    }

    fn should_send_online_notification(&self) -> bool {
        self.is_connected && self.notification_sent
    }

    fn mark_notification_sent(&mut self, level: u32) {
        self.notification_level = level;
        self.last_notification_time = Some(Local::now());
    }

    fn mark_online_notification_sent(&mut self) {
        self.notification_level = 0;
        self.cumulative_offline_duration = ChronoDuration::zero(); // 重置累计时长
    }
}

async fn tcp_ping(ip: &str, port: u16, timeout_ms: u64) -> Result<f64, std::io::Error> {
    let timeout_duration = Duration::from_millis(timeout_ms);
    let address = format!("{}:{}", ip, port);

    let start = Instant::now();

    match tokio::time::timeout(timeout_duration, TcpStream::connect(&address)).await {
        Ok(Ok(_stream)) => {
            let latency = start.elapsed();
            Ok(latency.as_micros() as f64 / 1000.0)
        },
        Ok(Err(e)) => Err(e),
        Err(_) => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "Connection timeout")),
    }
}

async fn ping_single_ip(
    ip: String,
    stats: Arc<Mutex<PingStats>>,
    port: u16,
    timeout_ms: u64,
    pool: Pool<PostgresConnectionManager<NoTls>>, // 新增参数
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let result = tcp_ping(&ip, port, timeout_ms).await;

    {
        let mut stats_guard = stats.lock().await;

        match result {
            Ok(latency) => {
                stats_guard.record_success(latency, Some(&pool));
            },
            Err(_) => {
                stats_guard.record_failure(Some(&pool));
            }
        }

        println!("{}", stats_guard.format_output());
    }

    Ok(())
}

async fn run_ping_cycle(
    ips: Vec<String>,
    stats_map: &HashMap<String, Arc<Mutex<PingStats>>>,
    concurrent: usize,
    port: u16,
    timeout_ms: u64,
    pool: Pool<PostgresConnectionManager<NoTls>>, // 新增参数
) {
    let mut tasks = Vec::new();

    for ip in ips {
        if let Some(stats) = stats_map.get(&ip) {
            let task = tokio::spawn(ping_single_ip(
                ip.clone(),
                stats.clone(),
                port,
                timeout_ms,
                pool.clone(), // 传递连接池
            ));
            tasks.push(task);

            // 并发控制逻辑保持不变...
            if tasks.len() >= concurrent {
                let (result, _, remaining_tasks) = futures::future::select_all(tasks).await;
                tasks = remaining_tasks;

                match result {
                    Ok(Ok(())) => {},
                    Ok(Err(e)) => {
                        eprintln!("Ping task error: {}", e);
                    }
                    Err(e) => {
                        eprintln!("Task execution error: {}", e);
                    }
                }
            }
        }
    }

    // 等待剩余任务完成
    for task in tasks {
        match task.await {
            Ok(Ok(())) => {},
            Ok(Err(e)) => {
                eprintln!("Ping task error: {}", e);
            }
            Err(e) => {
                eprintln!("Task execution error: {}", e);
            }
        }
    }
}

async fn create_db_pool(db_config: &DatabaseConfig) -> anyhow::Result<Pool<PostgresConnectionManager<NoTls>>> {
    let connection_string = format!(
        "host={} port={} user={} password={} dbname={}",
        db_config.host, db_config.port, db_config.username, db_config.password, db_config.database
    );

    let manager = PostgresConnectionManager::new(
        connection_string.parse()?,
        NoTls,
    );

    let pool = Pool::builder()
        .max_size(db_config.max_connections)
        .build(manager)
        .await?;

    Ok(pool)
}

// 修改数据库表结构
async fn init_database(pool: &Pool<PostgresConnectionManager<NoTls>>) -> anyhow::Result<()> {
    let conn = pool.get().await?;

    // 创建专用 schema（如果不存在）
    conn.execute(
        "CREATE SCHEMA IF NOT EXISTS rfping",
        &[],
    ).await?;

    // 创建 ip_status 表 - 包含所有新字段
    conn.execute(
        "CREATE TABLE IF NOT EXISTS rfping.ip_status (
            ip VARCHAR(45) PRIMARY KEY,
            status VARCHAR(10) NOT NULL,
            timestamp TIMESTAMPTZ NOT NULL,
            latency FLOAT,
            seq INTEGER NOT NULL DEFAULT 0,
            successes INTEGER NOT NULL DEFAULT 0,
            failures INTEGER NOT NULL DEFAULT 0,
            total_latency FLOAT NOT NULL DEFAULT 0,
            min_latency FLOAT,
            max_latency FLOAT NOT NULL DEFAULT 0,
            -- 新增字段用于状态持久化
            last_status_change TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            notification_level INTEGER NOT NULL DEFAULT 0,
            cumulative_offline_seconds BIGINT NOT NULL DEFAULT 0
        )",
        &[],
    ).await?;

    // 检查并添加缺失的列（用于处理现有表的迁移）
    let columns_to_add = vec![
        ("last_status_change", "TIMESTAMPTZ NOT NULL DEFAULT NOW()"),
        ("notification_level", "INTEGER NOT NULL DEFAULT 0"),
        ("cumulative_offline_seconds", "BIGINT NOT NULL DEFAULT 0"),
    ];

    for (column_name, column_type) in columns_to_add {
        let column_exists: bool = conn.query_one(
            "SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'rfping'
                AND table_name = 'ip_status'
                AND column_name = $1
            )",
            &[&column_name],
        ).await?.get(0);

        if !column_exists {
            println!("Adding missing column: {}", column_name);
            conn.execute(
                &format!("ALTER TABLE rfping.ip_status ADD COLUMN {} {}", column_name, column_type),
                &[],
            ).await?;
        }
    }

    // 创建其他表和索引...
    conn.execute(
        "CREATE TABLE IF NOT EXISTS rfping.ip_offline_periods (
            id SERIAL PRIMARY KEY,
            ip VARCHAR(45) NOT NULL,
            start_time TIMESTAMPTZ NOT NULL,
            end_time TIMESTAMPTZ,
            duration_seconds INTEGER
        )",
        &[],
    ).await?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_ip_status_ip_timestamp ON rfping.ip_status(ip, timestamp)",
        &[],
    ).await?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_ip_offline_periods_ip ON rfping.ip_offline_periods(ip)",
        &[],
    ).await?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_ip_offline_periods_end_time ON rfping.ip_offline_periods(end_time)",
        &[],
    ).await?;

    // 清理7天前的离线记录
    let cleaned_count = conn.execute(
        "DELETE FROM rfping.ip_offline_periods WHERE end_time < NOW() - INTERVAL '7 days'",
        &[]
    ).await?;

    if cleaned_count > 0 {
        println!("Cleaned up {} old offline records (older than 7 days)", cleaned_count);
    }

    Ok(())
}

// 修改状态记录函数，保存新字段
async fn log_ip_status(
    pool: &Pool<PostgresConnectionManager<NoTls>>,
    ip: &str,
    status: &str,
    latency: Option<f64>,
    seq: u32,
    successes: u32,
    failures: u32,
    total_latency: f64,
    min_latency: Option<f64>,
    max_latency: f64,
    last_status_change: DateTime<Local>,
    notification_level: u32,
    cumulative_offline_duration: ChronoDuration,
) -> anyhow::Result<()> {
    let mut conn = pool.get().await?;
    let timestamp_utc: DateTime<Utc> = Local::now().into();
    let last_status_change_utc: DateTime<Utc> = last_status_change.into();
    let cumulative_offline_seconds = cumulative_offline_duration.num_seconds();

    // 使用 UPSERT 操作，每个 IP 只保留最新记录
    let transaction = conn.transaction().await?;

    transaction.execute(
        "INSERT INTO rfping.ip_status (ip, status, timestamp, latency, seq, successes, failures, total_latency, min_latency, max_latency, last_status_change, notification_level, cumulative_offline_seconds)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
         ON CONFLICT (ip)
         DO UPDATE SET
            status = EXCLUDED.status,
            timestamp = EXCLUDED.timestamp,
            latency = EXCLUDED.latency,
            seq = EXCLUDED.seq,
            successes = EXCLUDED.successes,
            failures = EXCLUDED.failures,
            total_latency = EXCLUDED.total_latency,
            min_latency = EXCLUDED.min_latency,
            max_latency = EXCLUDED.max_latency,
            last_status_change = EXCLUDED.last_status_change,
            notification_level = EXCLUDED.notification_level,
            cumulative_offline_seconds = EXCLUDED.cumulative_offline_seconds",
        &[&ip, &status, &timestamp_utc, &latency, &(seq as i32), &(successes as i32), &(failures as i32),
            &total_latency, &min_latency, &max_latency, &last_status_change_utc, &(notification_level as i32), &cumulative_offline_seconds],
    ).await?;

    transaction.commit().await?;

    Ok(())
}

async fn log_offline_period(
    pool: &Pool<PostgresConnectionManager<NoTls>>,
    ip: &str,
    start_time: DateTime<Local>,
    end_time: DateTime<Local>,
) -> anyhow::Result<()> {
    let mut conn = pool.get().await?;
    let duration = end_time.signed_duration_since(start_time).num_seconds();
    let start_time_utc: DateTime<Utc> = start_time.into();
    let end_time_utc: DateTime<Utc> = end_time.into();

    // 使用事务确保数据提交
    let transaction = conn.transaction().await?;

    transaction.execute(
        "INSERT INTO rfping.ip_offline_periods (ip, start_time, end_time, duration_seconds) VALUES ($1, $2, $3, $4)",
        &[&ip, &start_time_utc, &end_time_utc, &(duration as i32)],
    ).await?;

    // 清理7天前的记录 - 修复 RETURNING 子句错误
    let cleaned_count = transaction.execute(
        "DELETE FROM rfping.ip_offline_periods WHERE end_time < NOW() - INTERVAL '7 days'",
        &[],
    ).await?;

    transaction.commit().await?;

    if cleaned_count > 0 {
        println!("Cleaned up {} old offline records during insert", cleaned_count);
    }

    println!("Successfully committed offline period to database: {} - {}s", ip, duration);
    Ok(())
}

fn send_wechat_notification(
    wechat_config: &WechatEnterpriseConfig,
    recipients: &[String],
    subject: &str,
    message: &str,
) -> anyhow::Result<()> {
    let token_url = format!(
        "https://qyapi.weixin.qq.com/cgi-bin/gettoken?corpid={}&corpsecret={}",
        wechat_config.client_id, wechat_config.agent_app_secret
    );

    let token_response: serde_json::Value = ureq::get(&token_url)
        .call()
        .map_err(|e| anyhow::anyhow!("Failed to get token: {}", e))?
        .into_json()
        .map_err(|e| anyhow::anyhow!("Failed to parse token response: {}", e))?;

    let access_token = token_response["access_token"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("Failed to get access token"))?;

    // 发送消息
    let message_url = format!(
        "https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={}",
        access_token
    );

    let recipient_list = recipients.join("|");

    let message_data = serde_json::json!({
        "touser": recipient_list,
        "msgtype": "text",
        "agentid": wechat_config.agent_id,
        "text": {
            "content": format!("{}\n\n{}", subject, message)
        },
        "safe": 0
    });

    let response: serde_json::Value = ureq::post(&message_url)
        .send_json(message_data)
        .map_err(|e| anyhow::anyhow!("Failed to send message: {}", e))?
        .into_json()
        .map_err(|e| anyhow::anyhow!("Failed to parse message response: {}", e))?;

    if response["errcode"].as_i64() != Some(0) {
        return Err(anyhow::anyhow!("WeChat API error: {}", response));
    }

    println!("WeChat notification sent successfully");
    Ok(())
}

// 从数据库加载之前的状态
async fn load_previous_state(
    pool: &Pool<PostgresConnectionManager<NoTls>>,
    ips: &[String],
    packet_size: usize,
) -> anyhow::Result<HashMap<String, Arc<Mutex<PingStats>>>> {
    let mut stats_map = HashMap::new();
    let conn = pool.get().await?;

    for ip in ips {
        let rows = conn.query(
            "SELECT status, last_status_change, notification_level, cumulative_offline_seconds
             FROM rfping.ip_status
             WHERE ip = $1",
            &[&ip],
        ).await?;

        if let Some(row) = rows.get(0) {
            // 从数据库恢复状态
            let status: String = row.get(0);
            let last_status_change_utc: DateTime<Utc> = row.get(1);
            let notification_level: i32 = row.get(2);
            let cumulative_offline_seconds: i64 = row.get(3);

            let last_status_change: DateTime<Local> = last_status_change_utc.with_timezone(&Local);

            let stats = PingStats::from_db_row(
                ip.clone(),
                packet_size,
                &status,
                last_status_change,
                notification_level as u32,
                cumulative_offline_seconds,
            );

            stats_map.insert(ip.clone(), Arc::new(Mutex::new(stats)));
            println!("Restored previous state for {}: status={}, last_change={}",
                     ip, status, last_status_change.format("%Y-%m-%d %H:%M:%S"));
        } else {
            // 新IP，创建新状态
            let stats = Arc::new(Mutex::new(PingStats::new(ip.clone(), packet_size)));
            stats_map.insert(ip.clone(), stats);
            println!("Created new state for {}", ip);
        }
    }

    Ok(stats_map)
}

fn format_duration_short(duration: ChronoDuration) -> String {
    let total_seconds = duration.num_seconds();

    if total_seconds < 60 {
        format!("{}s", total_seconds)
    } else if total_seconds < 3600 {
        format!("{}m", total_seconds / 60)
    } else if total_seconds < 86400 {
        format!("{}h{}m", total_seconds / 3600, (total_seconds % 3600) / 60)
    } else {
        format!("{}d{}h", total_seconds / 86400, (total_seconds % 86400) / 3600)
    }
}


// 修改通知检查函数，使用新的多级通知机制
async fn check_and_send_notifications(
    stats_map: &HashMap<String, Arc<Mutex<PingStats>>>,
    wechat_config: &WechatEnterpriseConfig,
    notification_config: &NotificationConfig,
    pool: &Pool<PostgresConnectionManager<NoTls>>,
) -> anyhow::Result<()> {

    // 收集所有离线设备信息用于汇总
    let mut offline_summary = String::new();
    let mut offline_devices = Vec::new();
    let mut total_offline_count = 0;

    for (ip, stats_arc) in stats_map {
        let stats = stats_arc.lock().await;
        if !stats.is_connected {
            total_offline_count += 1;
            let offline_duration = stats.current_offline_duration();
            offline_devices.push((
                ip.clone(),
                offline_duration,
                stats.last_status_change
            ));
        }
    }

    // 按离线时长排序（从长到短）
    offline_devices.sort_by(|a, b| b.1.cmp(&a.1));

    // 构建离线设备汇总信息
    if total_offline_count > 0 {
        offline_summary.push_str(&format!("\n\n📊 当前离线设备汇总 (共{}台):\n", total_offline_count));
        offline_summary.push_str(&format!("{:<15} {:<12} {:<20}\n", "IP地址", "离线时长", "开始时间"));
        offline_summary.push_str(&format!("{:-<15} {:-<12} {:-<20}\n", "", "", ""));

        for (ip, duration, start_time) in offline_devices.iter().take(10) { // 最多显示10台
            offline_summary.push_str(&format!(
                "{:<15} {:<12} {:<20}\n",
                ip,
                format_duration_short(*duration),
                start_time.format("%m-%d %H:%M")
            ));
        }

        if total_offline_count > 10 {
            offline_summary.push_str(&format!("... 还有{}台设备离线\n", total_offline_count - 10));
        }
    } else {
        offline_summary.push_str("\n\n✅ 所有设备当前在线");
    }

    // 检查每个设备是否需要发送通知
    for (ip, stats_arc) in stats_map {
        let mut stats = stats_arc.lock().await;

        // 使用新的多级通知检查
        if let Some(notification_level) = stats.should_send_notification(notification_config.offline_threshold_minutes) {
            match notification_level {
                0 => {
                    // 上线通知
                    let subject = format!("✅ 设备恢复在线: {}", ip);
                    let total_offline_duration = stats.current_offline_duration();
                    let message = format!(
                        "设备 {} 已恢复在线\n\
                         离线持续时间: {}\n\
                         恢复时间: {}{}",
                        ip,
                        format_duration(total_offline_duration),
                        Local::now().format("%Y-%m-%d %H:%M:%S"),
                        offline_summary
                    );

                    if send_notification_internal(wechat_config, notification_config, &subject, &message).await {
                        stats.mark_online_notification_sent();
                        println!("Sent online notification for {}", ip);
                    }
                }
                1 => {
                    // 一级通知：首次离线
                    let subject = format!("⚠️ 设备离线告警: {}", ip);
                    let total_offline_duration = stats.current_offline_duration();
                    let message = format!(
                        "设备 {} 已离线超过 {} 分钟\n\
                         离线开始时间: {}\n\
                         累计离线时长: {}\n\
                         告警级别: 初级{}\n\
                         \n💡 建议：检查网络连接",
                        ip,
                        notification_config.offline_threshold_minutes,
                        stats.last_status_change.format("%Y-%m-%d %H:%M:%S"),
                        format_duration(total_offline_duration),
                        offline_summary
                    );

                    if send_notification_internal(wechat_config, notification_config, &subject, &message).await {
                        stats.mark_notification_sent(1);
                        println!("Sent level 1 offline notification for {}", ip);
                    }
                }
                2 => {
                    // 二级通知：持续离线
                    let subject = format!("🔴 设备持续离线告警: {}", ip);
                    let total_offline_duration = stats.current_offline_duration();
                    let message = format!(
                        "设备 {} 持续离线已超过 {} 分钟\n\
                         离线开始时间: {}\n\
                         累计离线时长: {}\n\
                         告警级别: 中级{}\n\
                         \n💡 建议：检查设备电源和网络连接",
                        ip,
                        notification_config.offline_threshold_minutes * 2,
                        stats.last_status_change.format("%Y-%m-%d %H:%M:%S"),
                        format_duration(total_offline_duration),
                        offline_summary
                    );

                    if send_notification_internal(wechat_config, notification_config, &subject, &message).await {
                        stats.mark_notification_sent(2);
                        println!("Sent level 2 offline notification for {}", ip);
                    }
                }
                3 => {
                    // 三级通知：严重离线
                    let subject = format!("🚨 设备严重离线告警: {}", ip);
                    let total_offline_duration = stats.current_offline_duration();
                    let message = format!(
                        "设备 {} 严重离线已超过 {} 分钟\n\
                         离线开始时间: {}\n\
                         累计离线时长: {}\n\
                         告警级别: 严重{}\n\
                         \n💡 建议：立即进行现场检查",
                        ip,
                        notification_config.offline_threshold_minutes * 3,
                        stats.last_status_change.format("%Y-%m-%d %H:%M:%S"),
                        format_duration(total_offline_duration),
                        offline_summary
                    );

                    if send_notification_internal(wechat_config, notification_config, &subject, &message).await {
                        stats.mark_notification_sent(3);
                        println!("Sent level 3 offline notification for {}", ip);
                    }
                }
                _ => {}
            }
        }

        // 记录状态到数据库
        let status = if stats.is_connected { "online" } else { "offline" };
        let latency = if stats.is_connected { stats.last_latency } else { None };

        if let Err(e) = log_ip_status(
            pool,
            ip,
            status,
            latency,
            stats.seq,
            stats.successes,
            stats.failures,
            stats.total_latency,
            stats.min_latency,
            stats.max_latency,
            stats.last_status_change,
            stats.notification_level,
            stats.cumulative_offline_duration,
        ).await {
            eprintln!("Failed to log status for {}: {}", ip, e);
        }
    }

    Ok(())
}

fn load_ips_from_file(filename: &str) -> anyhow::Result<Vec<String>> {
    let file = File::open(filename)?;
    let reader = BufReader::new(file);
    let ips: Vec<String> = reader
        .lines()
        .filter_map(Result::ok)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    Ok(ips)
}

fn format_duration(duration: chrono::Duration) -> String {
    let total_seconds = duration.num_seconds();
    let hours = total_seconds / 3600;
    let minutes = (total_seconds % 3600) / 60;
    let seconds = total_seconds % 60;

    if hours > 0 {
        format!("{}h {}m {}s", hours, minutes, seconds)
    } else if minutes > 0 {
        format!("{}m {}s", minutes, seconds)
    } else {
        format!("{}s", seconds)
    }
}

fn generate_summary_content(stats_map: &HashMap<String, Arc<Mutex<PingStats>>>) -> String {
    let mut content = String::new();

    content.push_str(&format!("{}\n", "=".repeat(80)));
    content.push_str("FPING SUMMARY STATISTICS\n");
    content.push_str(&format!("{}\n", "=".repeat(80)));

    let mut ips: Vec<String> = stats_map.keys().cloned().collect();
    ips.sort();

    for ip in ips {
        if let Some(stats) = stats_map.get(&ip) {
            let stats_guard = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    stats.lock().await
                })
            });

            let stats = stats_guard.clone();
            drop(stats_guard);

            content.push_str(&format!("{}\n", stats.format_summary()));
        }
    }

    content
}

fn generate_report_content(stats_map: &HashMap<String, Arc<Mutex<PingStats>>>) -> String {
    let mut content = String::new();

    content.push_str(&generate_summary_content(stats_map));
    content.push_str("\n\n");

    content.push_str(&format!("{}\n", "=".repeat(80)));
    content.push_str("DISCONNECTION REPORT\n");
    content.push_str(&format!("{}\n", "=".repeat(80)));
    content.push_str(&format!("Generated at: {}\n\n", Local::now().format("%Y-%m-%d %H:%M:%S")));

    let mut ips: Vec<String> = stats_map.keys().cloned().collect();
    ips.sort();

    for ip in ips {
        if let Some(stats) = stats_map.get(&ip) {
            let stats_guard = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    stats.lock().await
                })
            });

            let stats = stats_guard.clone();
            drop(stats_guard);

            content.push_str(&format!("IP: {}\n", ip));
            content.push_str(&format!("Final Statistics: {} sent, {} received, {:.0}% loss\n",
                                      stats.seq, stats.successes, stats.loss_rate()));

            if stats.successes > 0 {
                let min_lat = stats.min_latency.unwrap_or(0.0);
                content.push_str(&format!("Latency: min={:.2}ms, avg={:.2}ms, max={:.2}ms\n",
                                          min_lat, stats.avg_latency(), stats.max_latency));
            } else {
                content.push_str("Latency: no successful connections\n");
            }

            if stats.disconnection_periods.is_empty() {
                content.push_str("No disconnections recorded\n");
            } else {
                content.push_str("Disconnection periods:\n");
                for (start, end) in &stats.disconnection_periods {
                    let duration = end.signed_duration_since(*start);
                    content.push_str(&format!("  • {} to {} (duration: {})\n",
                                              start.format("%Y-%m-%d %H:%M:%S"),
                                              end.format("%Y-%m-%d %H:%M:%S"),
                                              format_duration(duration)));
                }
            }
            content.push_str("\n");
        }
    }

    content
}

fn print_summary(stats_map: &HashMap<String, Arc<Mutex<PingStats>>>) {
    let content = generate_summary_content(stats_map);
    println!("{}", content);
}

fn save_report_to_file(stats_map: &HashMap<String, Arc<Mutex<PingStats>>>, filename: &str) -> anyhow::Result<()> {
    // 确保reports目录存在
    if let Some(parent) = std::path::Path::new(filename).parent() {
        fs::create_dir_all(parent)?;
    }

    let content = generate_report_content(stats_map);
    let mut file = File::create(filename)?;
    file.write_all(content.as_bytes())?;
    println!("Detailed report saved to: {}", filename);
    Ok(())
}

fn generate_default_output_filename() -> String {
    let now = Local::now();
    format!("reports/disconnection_report_{}.txt", now.format("%Y%m%d_%H%M%S"))
}

fn load_config(config_path: &str) -> anyhow::Result<AppConfig> {
    let config = config::Config::builder()
        .add_source(config::File::with_name(config_path))
        .build()?;

    config.try_deserialize().map_err(Into::into)
}

// 提取通知发送逻辑到单独函数
async fn send_notification_internal(
    wechat_config: &WechatEnterpriseConfig,
    notification_config: &NotificationConfig,
    subject: &str,
    message: &str,
) -> bool {
    let wechat_config_clone = wechat_config.clone();
    let recipients_clone = notification_config.recipients.clone();
    let subject_clone = subject.to_string();
    let message_clone = message.to_string();

    match tokio::task::spawn_blocking(move || {
        send_wechat_notification(&wechat_config_clone, &recipients_clone, &subject_clone, &message_clone)
    }).await {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            eprintln!("Failed to send notification: {}", e);
            false
        }
        Err(e) => {
            eprintln!("Task error for notification: {}", e);
            false
        }
    }
}

// 修改主函数，使用状态恢复
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // 加载配置
    let app_config = load_config(&args.config)?;

    // 初始化数据库连接池
    let db_pool = create_db_pool(&app_config.database).await?;
    init_database(&db_pool).await?;

    // 获取数据库版本和基本信息
    let conn = db_pool.get().await?;
    let version_row = conn.query_one("SELECT version()", &[]).await?;
    let version: String = version_row.get(0);

    let db_name_row = conn.query_one("SELECT current_database()", &[]).await?;
    let db_name: String = db_name_row.get(0);

    let user_row = conn.query_one("SELECT current_user", &[]).await?;
    let user: String = user_row.get(0);

    let server_addr_row = conn.query_one("SELECT inet_server_addr(), inet_server_port()", &[]).await?;
    let server_addr: Option<std::net::IpAddr> = server_addr_row.get(0);
    let server_port: i32 = server_addr_row.get(1);

    // 获取表记录数量
    let status_count_row = conn.query_one("SELECT COUNT(*) FROM rfping.ip_status", &[]).await?;
    let status_count: i64 = status_count_row.get(0);

    let offline_count_row = conn.query_one("SELECT COUNT(*) FROM rfping.ip_offline_periods", &[]).await?;
    let offline_count: i64 = offline_count_row.get(0);

    println!("Database initialized successfully");
    println!("{}", "=".repeat(60));
    println!("DATABASE INFORMATION:");
    println!("PostgreSQL Version: {}", version.lines().next().unwrap_or("Unknown"));
    println!("Database Name: {}", db_name);
    println!("Connected User: {}", user);
    println!("Server Address: {}:{}",
             server_addr.map(|addr| addr.to_string()).unwrap_or_else(|| "localhost".to_string()),
             server_port
    );
    println!("Table Records - ip_status: {}, ip_offline_periods: {}", status_count, offline_count);
    println!("{}", "=".repeat(60));

    // 确保连接在作用域结束时被释放
    drop(conn);

    // 加载IP列表
    let ips = load_ips_from_file(&args.file)?;
    if ips.is_empty() {
        anyhow::bail!("No valid IP addresses found in {}", args.file);
    }

    println!("Monitoring {} IP addresses...", ips.len());

    // 从数据库加载之前的状态（关键改进）
    let stats_map = load_previous_state(&db_pool, &ips, args.packet_size).await?;
    println!("State restoration completed");

    // 使用固定的输出文件名格式，放在reports目录下
    let output_filename = generate_default_output_filename();

    println!("rfping - Rust fping implementation");
    println!("Targets: {}", args.file);
    println!("Interval: {}ms, Concurrent: {}, Timeout: {}ms, Port: {}",
             args.interval, args.concurrent, args.timeout, args.port);
    println!("Report directory: reports/");
    println!("Notification threshold: {} minutes", app_config.notification.offline_threshold_minutes);
    println!("Notification levels: 1={}min, 2={}min, 3={}min",
             app_config.notification.offline_threshold_minutes,
             app_config.notification.offline_threshold_minutes * 2,
             app_config.notification.offline_threshold_minutes * 3);
    println!("{}", "=".repeat(60));

    let stats_map_clone = stats_map.clone();
    let output_file = output_filename.clone();
    let db_pool_clone = db_pool.clone();

    // 设置Ctrl+C信号处理
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::mpsc::channel(1);

    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        println!("\n{}", "=".repeat(60));
        println!("Shutting down... Generating reports.");
        let _ = shutdown_tx.send(()).await;
    });

    // 持续运行模式
    println!("Continuous monitoring mode - Press Ctrl+C to stop and generate reports");
    let interval = Duration::from_millis(args.interval);

    // 通知检查间隔（每分钟检查一次）
    let notification_interval = Duration::from_secs(60);
    let mut last_notification_check = Instant::now();

    // 使用select!来同时处理ping循环和关闭信号
    let mut running = true;
    while running {
        tokio::select! {
            _ = async {
                let cycle_start = Instant::now();

                run_ping_cycle(
                    ips.clone(),
                    &stats_map,
                    args.concurrent,
                    args.port,
                    args.timeout,
                    db_pool.clone(), // 传递连接池
                ).await;

                // 检查是否需要发送通知
                if last_notification_check.elapsed() >= notification_interval {
                    if let Err(e) = check_and_send_notifications(
                        &stats_map,
                        &app_config.wechat_enterprise,
                        &app_config.notification,
                        &db_pool,
                    ).await {
                        eprintln!("Error checking notifications: {}", e);
                    }
                    last_notification_check = Instant::now();
                }

                // 等待直到下一个周期开始
                let elapsed = cycle_start.elapsed();
                if elapsed < interval {
                    sleep(interval - elapsed).await;
                }
            } => {},
            _ = shutdown_rx.recv() => {
                running = false;
            }
        }
    }

    // 关闭处理 - 确保所有数据库操作完成
    println!("Performing final database operations...");

    // 最终化所有统计数据
    for (_, stats) in &stats_map_clone {
        let mut stats_guard = stats.lock().await;
        stats_guard.finalize();

        // 记录最终的离线时间段到数据库
        for (start, end) in &stats_guard.disconnection_periods {
            if let Err(e) = log_offline_period(&db_pool_clone, &stats_guard.ip, *start, *end).await {
                eprintln!("Failed to log offline period for {}: {}", stats_guard.ip, e);
            }
        }
    }

    // 等待所有数据库操作完成
    sleep(Duration::from_secs(2)).await;

    // 只打印摘要到控制台，不打印详细报告
    print_summary(&stats_map_clone);
    println!();

    // 保存详细报告到文件
    if let Err(e) = save_report_to_file(&stats_map_clone, &output_file) {
        eprintln!("Error saving report to file: {}", e);
    }

    println!("Shutdown complete. Report saved to: {}", output_file);
    println!("All states have been persisted to database. Next startup will continue from current state.");

    Ok(())
}