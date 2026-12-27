use super::{
    super::{DatabasePermission, identifier::UserIdentifier, socket::PinnedSocket},
    DatabaseConnection, QueryResult, QueryUser, import_account,
};
use futures_util::StreamExt;
use sqlx::{
    Column, Connection, Decode, Either, Executor, MySql, Row,
    mysql::{MySqlConnectOptions, MySqlConnection, MySqlRow},
};
use std::path::{Path, PathBuf};

pub const ADMIN_USER: &str = "root";

const ER_NONEXISTING_GRANT: u16 = 1141;
const READ_ONLY_PRIVILEGES: &str =
    "SELECT, SHOW VIEW, EXECUTE, CREATE TEMPORARY TABLES, LOCK TABLES";

pub fn connect_options(
    socket: &Path,
    database: Option<&str>,
    user: Option<&QueryUser>,
) -> MySqlConnectOptions {
    let options = MySqlConnectOptions::new().socket(socket);
    let options = match user {
        Some(user) => options
            .username(&user.identifier.to_string())
            .password(&user.password),
        None => options.username(ADMIN_USER),
    };

    match database {
        Some(database) => options.database(database),
        None => options,
    }
}

#[inline]
fn quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

#[inline]
fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn error_number(err: &anyhow::Error) -> Option<u16> {
    match err.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::Database(server)) => server
            .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .map(|server| server.number()),
        _ => None,
    }
}

fn duplicate_database(err: anyhow::Error) -> anyhow::Error {
    const ER_DB_CREATE_EXISTS: u16 = 1007;

    match error_number(&err) {
        Some(ER_DB_CREATE_EXISTS) => crate::response::DisplayError::new("database already exists")
            .with_status(axum::http::StatusCode::CONFLICT)
            .into(),
        _ => err,
    }
}

fn row_values(row: &MySqlRow) -> Vec<serde_json::Value> {
    (0..row.columns().len())
        .map(|ordinal| {
            let value = match row.try_get_raw(ordinal) {
                Ok(value) => value,
                Err(_) => return serde_json::Value::Null,
            };

            match <&[u8] as Decode<MySql>>::decode(value) {
                Ok(bytes) => serde_json::Value::String(String::from_utf8_lossy(bytes).into_owned()),
                Err(_) => serde_json::Value::Null,
            }
        })
        .collect()
}

pub struct MariadbConnection {
    socket: PathBuf,
    user: Option<QueryUser>,
}

impl MariadbConnection {
    pub fn new(socket: PathBuf, user: Option<QueryUser>) -> Self {
        Self { socket, user }
    }

    async fn conn(&self, database: Option<&str>) -> anyhow::Result<MySqlConnection> {
        let socket = PinnedSocket::open(&self.socket)?;

        Ok(MySqlConnection::connect_with(&connect_options(
            &socket.path(),
            database,
            self.user.as_ref(),
        ))
        .await?)
    }

    async fn execute(&self, sql: String) -> anyhow::Result<()> {
        let mut conn = self.conn(None).await?;
        conn.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(sql)))
            .await?;
        let _ = conn.close().await;
        Ok(())
    }
}

#[async_trait::async_trait]
impl DatabaseConnection for MariadbConnection {
    async fn create_user(&self, user: &UserIdentifier, password: &str) -> anyhow::Result<()> {
        self.execute(format!(
            "CREATE USER {}@'%' IDENTIFIED BY {}",
            quote_literal(&user.to_string()),
            quote_literal(password)
        ))
        .await
    }

    async fn update_user_password(
        &self,
        user: &UserIdentifier,
        password: &str,
    ) -> anyhow::Result<()> {
        self.execute(format!(
            "ALTER USER {}@'%' IDENTIFIED BY {}",
            quote_literal(&user.to_string()),
            quote_literal(password)
        ))
        .await?;

        self.end_sessions(user).await
    }

    async fn delete_user(&self, user: &UserIdentifier) -> anyhow::Result<()> {
        self.execute(format!(
            "DROP USER IF EXISTS {}@'%'",
            quote_literal(&user.to_string())
        ))
        .await?;

        self.end_sessions(user).await
    }

    async fn end_sessions(&self, user: &UserIdentifier) -> anyhow::Result<()> {
        self.execute(format!(
            "KILL USER {}@'%'",
            quote_literal(&user.to_string())
        ))
        .await
    }

    async fn apply_permission(
        &self,
        user: &UserIdentifier,
        database: &str,
        permission: DatabasePermission,
    ) -> anyhow::Result<()> {
        let database = quote_ident(database);
        let user = quote_literal(&user.to_string());

        if let Err(err) = self
            .execute(format!(
                "REVOKE ALL PRIVILEGES ON {database}.* FROM {user}@'%'"
            ))
            .await
            && !matches!(error_number(&err), Some(ER_NONEXISTING_GRANT))
        {
            return Err(err);
        }

        let privileges = match permission {
            DatabasePermission::None => return Ok(()),
            DatabasePermission::ReadOnly => READ_ONLY_PRIVILEGES,
            DatabasePermission::ReadWrite => "ALL PRIVILEGES",
        };

        self.execute(format!("GRANT {privileges} ON {database}.* TO {user}@'%'"))
            .await
    }

    async fn create_database(&self, name: &str) -> anyhow::Result<()> {
        self.execute(format!("CREATE DATABASE {}", quote_ident(name)))
            .await
            .map_err(duplicate_database)
    }

    async fn delete_database(&self, name: &str) -> anyhow::Result<()> {
        self.execute(format!(
            "DROP DATABASE IF EXISTS {}; DROP USER IF EXISTS {}@'localhost'",
            quote_ident(name),
            quote_literal(&import_account(name))
        ))
        .await
    }

    async fn wipe_database(&self, name: &str) -> anyhow::Result<()> {
        let name = quote_ident(name);

        self.execute(format!(
            "DROP DATABASE IF EXISTS {name}; CREATE DATABASE {name}"
        ))
        .await
    }

    /// the account outlives the import as the definer of the restored views and triggers
    async fn prepare_import(&self, name: &str, password: &str) -> anyhow::Result<()> {
        let account = quote_literal(&import_account(name));
        let password = quote_literal(password);

        self.execute(format!(
            "CREATE USER IF NOT EXISTS {account}@'localhost' IDENTIFIED BY {password};
             ALTER USER {account}@'localhost' IDENTIFIED BY {password} ACCOUNT UNLOCK;
             GRANT ALL PRIVILEGES ON {}.* TO {account}@'localhost'",
            quote_ident(name)
        ))
        .await
    }

    async fn finish_import(&self, name: &str) -> anyhow::Result<()> {
        let account = import_account(name);

        self.execute(format!(
            "ALTER USER {account}@'localhost' ACCOUNT LOCK; KILL USER {account}@'localhost'",
            account = quote_literal(&account)
        ))
        .await?;

        // read only users may execute routines, which would run with the account's write access
        let mut conn = self.conn(None).await?;
        let routines: Vec<(String, String)> = sqlx::query_as(
            "SELECT CAST(ROUTINE_TYPE AS CHAR), CAST(ROUTINE_NAME AS CHAR)
             FROM information_schema.ROUTINES
             WHERE ROUTINE_SCHEMA = ? AND DEFINER = ? AND SECURITY_TYPE = 'DEFINER'
               AND ROUTINE_TYPE IN ('PROCEDURE', 'FUNCTION')",
        )
        .bind(name)
        .bind(format!("{account}@localhost"))
        .fetch_all(&mut conn)
        .await?;
        let _ = conn.close().await;

        for (kind, routine) in routines {
            self.execute(format!(
                "ALTER {kind} {}.{} SQL SECURITY INVOKER",
                quote_ident(name),
                quote_ident(&routine)
            ))
            .await?;
        }

        Ok(())
    }

    async fn get_size(&self, name: &str) -> anyhow::Result<i64> {
        let mut conn = self.conn(None).await?;
        let size: Option<i64> = sqlx::query_scalar(
            "SELECT CAST(SUM(data_length + index_length) AS SIGNED) FROM information_schema.tables WHERE table_schema = ?",
        )
        .bind(name)
        .fetch_one(&mut conn)
        .await?;
        let _ = conn.close().await;

        Ok(size.unwrap_or(0))
    }

    async fn query(&self, db: Option<&str>, query: &str) -> anyhow::Result<QueryResult> {
        let mut conn = self.conn(db).await?;

        let mut result = QueryResult::default();
        let mut new_set = true;
        let mut stream = sqlx::raw_sql(sqlx::AssertSqlSafe(query.to_owned())).fetch_many(&mut conn);

        while let Some(item) = stream.next().await {
            match item? {
                Either::Left(done) => {
                    result.rows_affected += done.rows_affected();
                    new_set = true;
                }
                Either::Right(row) => {
                    if new_set {
                        result.columns = row
                            .columns()
                            .iter()
                            .map(|column| column.name().to_owned())
                            .collect();
                        new_set = false;
                    }

                    result.rows.push(row_values(&row));
                }
            }
        }

        drop(stream);
        let _ = conn.close().await;

        Ok(result)
    }
}
