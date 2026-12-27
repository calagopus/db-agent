use super::{DatabasePermission, identifier::UserIdentifier};
use serde::Serialize;
use sha2::Digest;
use utoipa::ToSchema;

pub mod clickhouse;
pub mod mariadb;
pub mod mongodb;
pub mod postgres;
pub mod redis;

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct QueryUser {
    pub identifier: UserIdentifier,
    pub password: String,
}

#[derive(Debug, ToSchema, Default, Serialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub rows_affected: u64,
}

fn scoped_name(database: &str, suffix: &str) -> String {
    let digest = sha2::Sha256::digest(database.as_bytes());

    format!(
        "d{}_{suffix}",
        hex::encode(digest.get(..8).unwrap_or_default())
    )
}

/// the account a single database import runs as, limited to that database
pub fn import_account(database: &str) -> String {
    scoped_name(database, "im")
}

pub fn query_error(err: anyhow::Error) -> anyhow::Error {
    let message = if let Some(sqlx::Error::Database(err)) = err.downcast_ref::<sqlx::Error>() {
        Some(err.message().to_string())
    } else if let Some(err) = err.downcast_ref::<::redis::RedisError>() {
        matches!(
            err.kind(),
            ::redis::ErrorKind::Server(_) | ::redis::ErrorKind::Extension
        )
        .then(|| err.to_string())
    } else if let Some(::mongodb::error::ErrorKind::Command(err)) = err
        .downcast_ref::<::mongodb::error::Error>()
        .map(|err| &*err.kind)
    {
        Some(err.message.clone())
    } else {
        err.downcast_ref::<serde_json::Error>()
            .map(|err| err.to_string())
    };

    match message {
        Some(message) => crate::response::DisplayError::new(message)
            .with_status(axum::http::StatusCode::BAD_REQUEST)
            .into(),
        None => err,
    }
}

#[async_trait::async_trait]
pub trait DatabaseConnection: Send + Sync {
    async fn create_user(&self, user: &UserIdentifier, password: &str) -> anyhow::Result<()>;
    async fn update_user_password(
        &self,
        user: &UserIdentifier,
        password: &str,
    ) -> anyhow::Result<()>;
    async fn delete_user(&self, user: &UserIdentifier) -> anyhow::Result<()>;

    async fn end_sessions(&self, _user: &UserIdentifier) -> anyhow::Result<()> {
        Ok(())
    }

    async fn apply_permission(
        &self,
        user: &UserIdentifier,
        database: &str,
        permission: DatabasePermission,
    ) -> anyhow::Result<()>;

    async fn create_database(&self, name: &str) -> anyhow::Result<()>;
    async fn delete_database(&self, name: &str) -> anyhow::Result<()>;
    async fn get_size(&self, name: &str) -> anyhow::Result<i64>;

    async fn bootstrap_database(&self, _name: &str) -> anyhow::Result<()> {
        Ok(())
    }

    async fn wipe_database(&self, name: &str) -> anyhow::Result<()> {
        self.delete_database(name).await
    }

    async fn prepare_import(&self, _name: &str, _password: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn finish_import(&self, _name: &str) -> anyhow::Result<()> {
        Ok(())
    }

    async fn query(&self, db: Option<&str>, query: &str) -> anyhow::Result<QueryResult>;
}

impl super::Instance {
    pub async fn connection(&self) -> anyhow::Result<Box<dyn DatabaseConnection>> {
        self.ensure_online("reach the database").await?;

        self.acl_connection().await
    }

    pub(super) async fn get_query_user(
        &self,
        user: Option<uuid::Uuid>,
    ) -> anyhow::Result<Option<QueryUser>> {
        let Some(user) = user else {
            return Ok(None);
        };
        let user = self.get_user(user).await?.ok_or_else(|| {
            crate::response::DisplayError::new("user not found")
                .with_status(axum::http::StatusCode::NOT_FOUND)
        })?;

        Ok(Some(QueryUser {
            identifier: UserIdentifier::from_parts(user.uuid.as_fields().0, &user.username)?,
            password: user.password,
        }))
    }

    /// logs in as the user instead of the admin, a role switched to could be switched back
    pub async fn connection_as(
        &self,
        user: Option<uuid::Uuid>,
    ) -> anyhow::Result<Box<dyn DatabaseConnection>> {
        let Some(user) = self.get_query_user(user).await? else {
            return self.connection().await;
        };

        self.ensure_online("reach the database").await?;

        let socket = self.get_control_socket_path().await;
        let identifier = user.identifier.to_string();

        let database_type = self.data.read().await.database_type;
        Ok(match database_type {
            super::DatabaseType::Postgres => {
                Box::new(postgres::PostgresConnection::new(socket, Some(user)))
            }
            super::DatabaseType::Mariadb => {
                Box::new(mariadb::MariadbConnection::new(socket, Some(user)))
            }
            super::DatabaseType::Mongodb => {
                self.verify_mongodb_auth().await?;
                Box::new(mongodb::MongodbConnection::new(
                    socket,
                    Some((&identifier, &user.password)),
                )?)
            }
            super::DatabaseType::Redis => {
                return Err(crate::response::DisplayError::new(
                    "redis cannot run a query as a user",
                )
                .into());
            }
            super::DatabaseType::Clickhouse => Box::new(clickhouse::ClickhouseConnection::new(
                socket,
                Some((&identifier, &user.password)),
            )?),
        })
    }

    /// for the acl paths, which gate on ensure_acl_writable instead because a
    /// redis user is ours to store and needs no backend
    pub(super) async fn acl_connection(&self) -> anyhow::Result<Box<dyn DatabaseConnection>> {
        let socket = self.get_control_socket_path().await;

        let database_type = self.data.read().await.database_type;
        Ok(match database_type {
            super::DatabaseType::Postgres => {
                Box::new(postgres::PostgresConnection::new(socket, None))
            }
            super::DatabaseType::Mariadb => Box::new(mariadb::MariadbConnection::new(socket, None)),
            super::DatabaseType::Mongodb => {
                self.ensure_root().await?;
                let root_password = self.data.read().await.root_password.clone();
                Box::new(mongodb::MongodbConnection::new(
                    socket,
                    root_password
                        .as_deref()
                        .map(|password| (mongodb::ROOT_USERNAME, password)),
                )?)
            }
            super::DatabaseType::Redis => Box::new(redis::RedisConnection::new(socket)),
            super::DatabaseType::Clickhouse => Box::new(self.clickhouse_connection().await?),
        })
    }

    pub(super) async fn clickhouse_connection(
        &self,
    ) -> anyhow::Result<clickhouse::ClickhouseConnection> {
        let socket = self.get_control_socket_path().await;

        self.ensure_root().await?;
        let root_password = self.data.read().await.root_password.clone();
        clickhouse::ClickhouseConnection::new(
            socket,
            root_password
                .as_deref()
                .map(|password| (clickhouse::ROOT_USERNAME, password)),
        )
    }
}
