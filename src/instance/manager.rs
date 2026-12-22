use super::{Credentials, DatabaseType, identifier::UserIdentifier, resources::ContainerState};
use futures_util::TryStreamExt;
use parking_lot::RwLock;
use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

pub struct ActiveWork(Arc<AtomicUsize>);

impl ActiveWork {
    fn new(active: &Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(active))
    }
}

impl Drop for ActiveWork {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
pub struct InstanceManager {
    instances: tokio::sync::RwLock<Vec<super::Instance>>,
    booted: AtomicBool,
    autostarts: Arc<AtomicUsize>,
    transfers: Arc<AtomicUsize>,
}

impl InstanceManager {
    pub async fn boot(&self, app_state: &crate::routes::State) {
        let mut states = Self::stored_states(app_state).await;

        let mut write = self.instances.write().await;

        let autostart_concurrency = app_state.config.load().boot_autostart_concurrency;
        let semaphore = Arc::new(Semaphore::new(autostart_concurrency));

        let mut instances_stream =
            sqlx::query_as::<_, crate::database::data::StoredInstance>("SELECT * FROM instances")
                .fetch(app_state.database.read());

        loop {
            let instance = match instances_stream.try_next().await {
                Ok(Some(instance)) => instance,
                Ok(None) => break,
                Err(err) => {
                    tracing::error!("failed to read stored instances: {err:#}");
                    break;
                }
            };

            let instance = super::Instance::new(instance, app_state.clone());
            let state = states.remove(&instance.uuid).unwrap_or_default();

            if let Err(err) = instance.resync_users().await {
                tracing::warn!(instance = %instance.uuid, "failed to resync users: {err}");
            }
            let attached = instance.attach_container().await;

            let autostart = !attached
                && autostart_concurrency > 0
                && matches!(state, ContainerState::Running | ContainerState::Starting)
                && instance.locked_state().is_none();

            if autostart {
                tokio::spawn({
                    let app_state = app_state.clone();
                    let semaphore = Arc::clone(&semaphore);
                    let instance = instance.clone();
                    let active = ActiveWork::new(&self.autostarts);

                    async move {
                        let _active = active;
                        tracing::info!(instance = %instance.uuid, "restoring instance state {state:?}");

                        tokio::time::sleep(Duration::from_secs(5)).await;
                        if instance.resource_usage().state != ContainerState::Offline {
                            return;
                        }

                        let Ok(_permit) = semaphore.acquire().await else {
                            return;
                        };

                        if app_state
                            .instance_manager
                            .get_instance(instance.uuid)
                            .await
                            .is_none()
                        {
                            return;
                        }

                        instance.check_disk_usage(&instance.resource_usage).await;

                        if let Err(err) = instance.start().await {
                            tracing::error!(instance = %instance.uuid, "failed to restore instance: {err:#}");
                        }
                    }
                });
            }

            write.push(instance);
        }

        drop(write);
        self.booted.store(true, Ordering::SeqCst);

        tokio::spawn({
            let app_state = app_state.clone();

            async move {
                let mut persisted: HashMap<uuid::Uuid, ContainerState> = HashMap::new();

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;

                    let states: Vec<(uuid::Uuid, ContainerState)> = app_state
                        .instance_manager
                        .get_instances()
                        .await
                        .iter()
                        .map(|i| (i.uuid, i.resource_usage().state))
                        .collect();

                    persisted.retain(|uuid, _| states.iter().any(|(u, _)| u == uuid));

                    for (uuid, state) in states {
                        if persisted.get(&uuid) == Some(&state) {
                            continue;
                        }

                        match Self::persist_state(&app_state.database, uuid, state).await {
                            Ok(_) => {
                                persisted.insert(uuid, state);
                            }
                            Err(err) => {
                                tracing::error!(instance = %uuid, "failed to persist instance state: {err:#}");
                            }
                        }
                    }
                }
            }
        });
    }

    #[inline]
    pub fn booted(&self) -> bool {
        self.booted.load(Ordering::SeqCst)
    }

    /// Instances restored by boot that have not finished starting yet.
    #[inline]
    pub fn autostarts(&self) -> usize {
        self.autostarts.load(Ordering::SeqCst)
    }

    /// Imports and exports in flight.
    #[inline]
    pub fn transfers(&self) -> usize {
        self.transfers.load(Ordering::SeqCst)
    }

    #[inline]
    pub fn track_transfer(&self) -> ActiveWork {
        ActiveWork::new(&self.transfers)
    }

    pub async fn persist(&self, database: &crate::database::Database) -> anyhow::Result<()> {
        if !self.booted() {
            anyhow::bail!("instances are still booting");
        }

        let states: Vec<(uuid::Uuid, ContainerState)> = self
            .get_instances()
            .await
            .iter()
            .map(|i| (i.uuid, i.resource_usage().state))
            .collect();

        for (uuid, state) in states {
            Self::persist_state(database, uuid, state).await?;
        }

        Ok(())
    }

    async fn persist_state(
        database: &crate::database::Database,
        uuid: uuid::Uuid,
        state: ContainerState,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE instances SET state = ? WHERE uuid = ?")
            .bind(state.to_str())
            .bind(uuid)
            .execute(database.write())
            .await?;

        Ok(())
    }

    async fn stored_states(
        app_state: &crate::routes::State,
    ) -> HashMap<uuid::Uuid, ContainerState> {
        let rows =
            match sqlx::query_as::<_, (uuid::Uuid, String)>("SELECT uuid, state FROM instances")
                .fetch_all(app_state.database.read())
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    tracing::error!("failed to read stored instance states: {err:#}");

                    return HashMap::new();
                }
            };

        rows.into_iter()
            .map(|(uuid, state)| {
                (
                    uuid,
                    ContainerState::from_db_str(&state).unwrap_or_default(),
                )
            })
            .collect()
    }

    #[inline]
    pub async fn get_instances(&self) -> tokio::sync::RwLockReadGuard<'_, Vec<super::Instance>> {
        self.instances.read().await
    }

    #[inline]
    pub async fn get_instance(&self, instance: uuid::Uuid) -> Option<super::Instance> {
        let instances = self.instances.read().await;

        instances.iter().find(|i| i.uuid == instance).cloned()
    }

    pub async fn create_instance(
        &self,
        app_state: &crate::routes::State,
        create: crate::database::data::StoredInstanceCreate,
    ) -> anyhow::Result<super::Instance> {
        let data = create.insert(&app_state.database).await?;

        let instance = super::Instance::new(data, app_state.clone());
        self.instances.write().await.push(instance.clone());

        Ok(instance)
    }

    pub async fn delete_instance(&self, instance: &super::Instance) -> anyhow::Result<()> {
        instance.destroy_container().await?;

        let config = &instance.app_state.config;
        for dir in [
            config.socket_path(instance.uuid),
            config.data_path(instance.uuid),
        ] {
            if let Err(err) = tokio::fs::remove_dir_all(&dir).await
                && err.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(instance = %instance.uuid, "failed to remove {}: {err}", dir.display());
            }
        }

        sqlx::query("DELETE FROM instances WHERE uuid = ?")
            .bind(instance.uuid)
            .execute(instance.app_state.database.write())
            .await?;

        self.instances
            .write()
            .await
            .retain(|i| i.uuid != instance.uuid);

        instance.route_inserter.clear();
        instance
            .app_state
            .database_route_manager
            .mariadb_versions
            .remove(instance.uuid);

        Ok(())
    }
}

type Table = RwLock<rustc_hash::FxHashMap<u32, Credentials>>;

#[derive(Default)]
pub struct DatabaseRouteManager {
    pub postgres: Table,
    pub mariadb: Table,
    pub mongodb: Table,
    pub redis: Table,
    pub clickhouse: Table,

    pub mariadb_versions: MariadbVersions,
}

type MariadbVersion = (u32, u32, u32);

#[derive(Default)]
pub struct MariadbVersions {
    versions: RwLock<rustc_hash::FxHashMap<uuid::Uuid, (MariadbVersion, Arc<str>)>>,
}

impl MariadbVersions {
    /// ignores anything that is not a mariadb version, keeping the instance's previous one
    pub fn set(&self, instance: uuid::Uuid, version: &str) -> bool {
        if version.len() > 60
            || !version.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
            || !version.to_ascii_lowercase().contains("mariadb")
        {
            return false;
        }

        let mut parts = version
            .strip_prefix("5.5.5-")
            .unwrap_or(version)
            .split(|c: char| !c.is_ascii_digit())
            .map(|part| part.parse::<u32>().ok());
        let (Some(Some(major)), Some(Some(minor)), Some(Some(patch))) =
            (parts.next(), parts.next(), parts.next())
        else {
            return false;
        };

        self.versions
            .write()
            .insert(instance, ((major, minor, patch), Arc::from(version)));

        true
    }

    pub fn remove(&self, instance: uuid::Uuid) {
        self.versions.write().remove(&instance);
    }

    pub fn lowest(&self) -> Option<Arc<str>> {
        self.versions
            .read()
            .values()
            .min_by_key(|(parsed, _)| *parsed)
            .map(|(_, version)| Arc::clone(version))
    }
}

impl DatabaseRouteManager {
    pub fn table(&self, r#type: DatabaseType) -> &Table {
        match r#type {
            DatabaseType::Postgres => &self.postgres,
            DatabaseType::Mariadb => &self.mariadb,
            DatabaseType::Mongodb => &self.mongodb,
            DatabaseType::Redis => &self.redis,
            DatabaseType::Clickhouse => &self.clickhouse,
        }
    }

    pub fn find(&self, r#type: DatabaseType, user: &UserIdentifier) -> Option<Credentials> {
        self.table(r#type).read().get(&user.short_uuid()).cloned()
    }

    pub fn inserter(
        self: &Arc<Self>,
        instance: Weak<super::InnerInstance>,
        r#type: DatabaseType,
    ) -> DatabaseRouteTableInserter {
        DatabaseRouteTableInserter::new(self.clone(), instance, r#type)
    }
}

pub struct DatabaseRouteTableInserter {
    manager: Arc<DatabaseRouteManager>,
    instance: Weak<super::InnerInstance>,
    r#type: DatabaseType,

    inserted_users: RwLock<rustc_hash::FxHashSet<u32>>,
}

impl DatabaseRouteTableInserter {
    fn new(
        manager: Arc<DatabaseRouteManager>,
        instance: Weak<super::InnerInstance>,
        r#type: DatabaseType,
    ) -> Self {
        Self {
            manager,
            instance,
            r#type,
            inserted_users: RwLock::new(rustc_hash::FxHashSet::default()),
        }
    }

    fn get_instance(&self) -> Option<super::Instance> {
        self.instance.upgrade().map(super::Instance)
    }

    pub fn insert(&self, user: UserIdentifier, password: impl Into<Arc<str>>) {
        if !self.inserted_users.write().insert(user.short_uuid()) {
            return;
        }
        let Some(instance) = self.get_instance() else {
            return;
        };

        self.manager
            .table(self.r#type)
            .write()
            .insert(user.short_uuid(), Credentials::new(instance, password));
    }

    pub fn remove(&self, user: &UserIdentifier) {
        if !self.inserted_users.write().remove(&user.short_uuid()) {
            return;
        }

        if let Some(credentials) = self
            .manager
            .table(self.r#type)
            .write()
            .remove(&user.short_uuid())
        {
            credentials.revoked.cancel();
        }
    }

    pub fn end_sessions(&self, user: &UserIdentifier) {
        if !self.inserted_users.read().contains(&user.short_uuid()) {
            return;
        }

        if let Some(credentials) = self
            .manager
            .table(self.r#type)
            .write()
            .get_mut(&user.short_uuid())
        {
            std::mem::take(&mut credentials.revoked).cancel();
        }
    }

    pub fn clear(&self) {
        let mut inserted = self.inserted_users.write();
        let table = self.manager.table(self.r#type);
        let mut write = table.write();
        for user in inserted.drain() {
            if let Some(credentials) = write.remove(&user) {
                credentials.revoked.cancel();
            }
        }
    }
}

impl Drop for DatabaseRouteTableInserter {
    fn drop(&mut self) {
        let table = self.manager.table(self.r#type);
        let mut write = table.write();
        for user in self.inserted_users.get_mut().iter() {
            if let Some(credentials) = write.remove(user) {
                credentials.revoked.cancel();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIXED_10: &str = "5.5.5-10.6.21-MariaDB-ubu2004";
    const PLAIN_11: &str = "11.8.6-MariaDB-ubu2404";

    // MariadbVersions

    #[test]
    fn mariadb_versions_empty_has_no_lowest() {
        assert_eq!(MariadbVersions::default().lowest(), None);
    }

    #[test]
    fn mariadb_versions_prefixed_sorts_by_real_version_and_keeps_original() {
        let versions = MariadbVersions::default();

        assert!(versions.set(uuid::Uuid::new_v4(), PLAIN_11));
        assert!(versions.set(uuid::Uuid::new_v4(), PREFIXED_10));

        assert_eq!(versions.lowest().as_deref(), Some(PREFIXED_10));
    }

    #[test]
    fn mariadb_versions_compares_numerically() {
        let versions = MariadbVersions::default();

        assert!(versions.set(uuid::Uuid::new_v4(), "10.11.0-MariaDB"));
        assert!(versions.set(uuid::Uuid::new_v4(), "10.6.21-mariadb"));

        assert_eq!(versions.lowest().as_deref(), Some("10.6.21-mariadb"));
    }

    #[test]
    fn mariadb_versions_rejects_invalid() {
        let versions = MariadbVersions::default();
        let instance = uuid::Uuid::new_v4();

        for version in [
            "8.0.36",
            "",
            "10.6-MariaDB",
            "10.x.21-MariaDB",
            "10.6.21-MariaDB\n",
            "10.6.21-MariaDB-ü",
            &format!("10.6.21-MariaDB-{}", "a".repeat(60)),
        ] {
            assert!(!versions.set(instance, version), "{version:?}");
        }

        assert_eq!(versions.lowest(), None);
    }

    #[test]
    fn mariadb_versions_rejected_set_keeps_previous() {
        let versions = MariadbVersions::default();
        let instance = uuid::Uuid::new_v4();

        assert!(versions.set(instance, PLAIN_11));
        assert!(!versions.set(instance, "8.0.36"));

        assert_eq!(versions.lowest().as_deref(), Some(PLAIN_11));
    }

    #[test]
    fn mariadb_versions_lowest_follows_remove_and_reset() {
        let versions = MariadbVersions::default();
        let low = uuid::Uuid::new_v4();
        let high = uuid::Uuid::new_v4();

        assert!(versions.set(low, PREFIXED_10));
        assert!(versions.set(high, PLAIN_11));

        versions.remove(low);
        assert_eq!(versions.lowest().as_deref(), Some(PLAIN_11));

        versions.remove(low);
        assert!(versions.set(high, "11.9.0-MariaDB"));
        assert_eq!(versions.lowest().as_deref(), Some("11.9.0-MariaDB"));

        versions.remove(high);
        assert_eq!(versions.lowest(), None);
    }
}
