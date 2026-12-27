use super::{DatabaseType, executor::NetworkedContainerOptions};
use crate::net::{host_to_ip, is_blocked_ip, unbracket};
use futures_util::{StreamExt, TryStreamExt};
use mongodb::options::{AuthMechanism, ConnectionString, HostInfo, ServerAddress};
use std::{
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};
use url::Url;

const POSTGRES_OPTIONS: &[&str] = &[
    "application_name",
    "channel_binding",
    "client_encoding",
    "connect_timeout",
    "fallback_application_name",
    "gssencmode",
    "keepalives",
    "keepalives_count",
    "keepalives_idle",
    "keepalives_interval",
    "load_balance_hosts",
    "options",
    "port",
    "require_auth",
    "ssl_max_protocol_version",
    "ssl_min_protocol_version",
    "sslcompression",
    "sslmode",
    "sslnegotiation",
    "sslrootcert",
    "sslsni",
    "target_session_attrs",
    "tcp_user_timeout",
    "user",
];

const CONNECT_TIMEOUT: u64 = 10;
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

fn parse_url(url: &str, database_type: DatabaseType) -> anyhow::Result<Url> {
    let schemes: &[&str] = match database_type {
        DatabaseType::Postgres => &["postgres", "postgresql"],
        _ => &["mysql", "mariadb"],
    };

    let url = Url::parse(url).map_err(|err| {
        crate::response::DisplayError::new(format!("invalid connection string: {err}"))
    })?;

    if !schemes.contains(&url.scheme()) {
        return Err(crate::response::DisplayError::new(format!(
            "connection string for {} must use one of the schemes: {}",
            database_type.to_str(),
            schemes.join(", ")
        ))
        .into());
    }

    if url.host_str().unwrap_or_default().is_empty() {
        return Err(
            crate::response::DisplayError::new("connection string must contain a host").into(),
        );
    }

    // no scheme here has a fragment, but the url crate keeps everything past '#' out of
    // query_pairs() and host_str(). refusing beats dropping what the user asked for
    if url.fragment().is_some() {
        return Err(crate::response::DisplayError::new(
            "connection string must not contain a fragment",
        )
        .into());
    }

    Ok(url)
}

fn decode(value: &str) -> String {
    percent_encoding::percent_decode_str(value)
        .decode_utf8_lossy()
        .into_owned()
}

fn url_database(url: &Url) -> Option<String> {
    Some(decode(url.path().trim_start_matches('/'))).filter(|db| !db.is_empty())
}

fn checked_source_db(source_db: Option<String>) -> anyhow::Result<Option<String>> {
    if let Some(source_db) = &source_db {
        crate::instance::validate_source_database_name(source_db, &())
            .map_err(|err| crate::response::DisplayError::new(format!("source db {err}")))?;
    }

    Ok(source_db)
}

fn url_hosts(url: &Url) -> Vec<String> {
    url.host_str()
        .unwrap_or_default()
        .split(',')
        .map(str::to_string)
        .collect()
}

fn conninfo_pair(key: &str, value: &str) -> String {
    format!(
        "{key}='{}'",
        value.replace('\\', r"\\").replace('\'', r"\'")
    )
}

/// the url itself never reaches libpq, which can read another host out of it than the vetted one
fn postgres_conninfo(
    url: &Url,
    hosts: &[String],
    source_db: Option<&str>,
) -> anyhow::Result<(String, Option<String>)> {
    let mut password = url.password().map(decode);

    let hosts: Vec<&str> = hosts.iter().map(|host| unbracket(host)).collect();
    let mut pairs = vec![conninfo_pair("host", &hosts.join(","))];
    if let Some(port) = url.port() {
        let unset = ",".repeat(hosts.len().saturating_sub(1));
        pairs.push(conninfo_pair("port", &format!("{unset}{port}")));
    }
    if !url.username().is_empty() {
        pairs.push(conninfo_pair("user", &decode(url.username())));
    }
    if let Some(source_db) = source_db {
        pairs.push(conninfo_pair("dbname", source_db));
    }
    pairs.push(conninfo_pair(
        "connect_timeout",
        &CONNECT_TIMEOUT.to_string(),
    ));

    // not query_pairs(), libpq takes a '+' literally
    for pair in url.query().unwrap_or_default().split('&') {
        if pair.is_empty() {
            continue;
        }

        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let (key, value) = (decode(key), decode(value));

        match key.as_str() {
            "password" => password = Some(value),
            "ssl" if value == "true" => pairs.push(conninfo_pair("sslmode", "require")),
            key if POSTGRES_OPTIONS.contains(&key) => pairs.push(conninfo_pair(key, &value)),
            key => {
                return Err(crate::response::DisplayError::new(format!(
                    "connection string must not set '{key}'"
                ))
                .into());
            }
        }
    }

    Ok((pairs.join(" "), password))
}

fn mariadb_tls_flags(url: &Url) -> anyhow::Result<&'static str> {
    let (mut tls, mut verify) = (false, false);

    for (key, value) in url.query_pairs() {
        let key = key.to_ascii_lowercase();
        if !key.starts_with("ssl") && !key.starts_with("tls") {
            continue;
        }
        if !matches!(key.as_str(), "ssl-mode" | "sslmode" | "ssl") {
            return Err(crate::response::DisplayError::new(format!(
                "connection string must not set '{key}', use ssl-mode"
            ))
            .into());
        }

        match value.to_ascii_lowercase().as_str() {
            "disabled" | "disable" | "false" | "0" => {}
            "" | "true" | "1" | "allow" | "prefer" | "preferred" | "require" | "required" => {
                tls = true;
            }
            // the client has no mode that checks the chain but not the host name
            "verify_ca" | "verify-ca" | "verify_identity" | "verify-full" => verify = true,
            _ => {
                return Err(crate::response::DisplayError::new(format!(
                    "'{value}' is not a supported {key} value"
                ))
                .into());
            }
        }
    }

    Ok(match (verify, tls) {
        (true, _) => " --ssl --ssl-verify-server-cert",
        (false, true) => " --ssl",
        (false, false) => "",
    })
}

/// discovered replica set members are never vetted, so only the first given host is dialled
fn mongodb_direct_uri(url: &str, connection: &ConnectionString) -> anyhow::Result<String> {
    let (base, options) = url.split_once('?').unwrap_or((url, ""));
    let base = base.strip_prefix("mongodb://").unwrap_or(base);
    let (userinfo, base) = match base.rsplit_once('@') {
        Some((userinfo, base)) => (format!("{userinfo}@"), base),
        None => (String::new(), base),
    };
    let (hosts, database) = base.split_once('/').unwrap_or((base, ""));
    let host = hosts.split(',').next().unwrap_or_default();

    if options.contains('@') {
        return Err(crate::response::DisplayError::new(
            "connection string options must percent-encode '@'",
        )
        .into());
    }
    if !host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':' | '[' | ']'))
    {
        return Err(
            crate::response::DisplayError::new("connection string has an invalid host").into(),
        );
    }
    // fetches its token from the cloud metadata address
    if connection
        .credential
        .as_ref()
        .is_some_and(|credential| credential.mechanism == Some(AuthMechanism::MongoDbOidc))
    {
        return Err(crate::response::DisplayError::new("MONGODB-OIDC is not supported").into());
    }

    match connection.direct_connection {
        Some(true) => return Ok(url.to_string()),
        Some(false) => {
            return Err(crate::response::DisplayError::new(
                "connection string must not set directConnection=false",
            )
            .into());
        }
        None => {}
    }

    let separator = if options.is_empty() { "" } else { "&" };

    Ok(format!(
        "mongodb://{userinfo}{host}/{database}?{options}{separator}directConnection=true"
    ))
}

async fn vetted_hosts(
    hosts: &[String],
    blocked: &[cidr::IpCidr],
) -> anyhow::Result<Vec<(String, std::net::IpAddr)>> {
    if blocked.is_empty() {
        return Ok(Vec::new());
    }

    let refuse = |host: &str, ip: std::net::IpAddr| {
        tracing::warn!("blocking internal IP address in remote import: {host} -> {ip}");

        crate::response::DisplayError::new("the requested address is blocked")
    };

    let mut pinned = Vec::new();
    for host in hosts {
        if let Some(ip) = host_to_ip(host) {
            if is_blocked_ip(blocked, &ip) {
                return Err(refuse(host, ip).into());
            }

            continue;
        }

        let addresses: Vec<_> = tokio::net::lookup_host((host.as_str(), 0))
            .await
            .map_err(|err| {
                crate::response::DisplayError::new(format!("failed to resolve '{host}': {err}"))
            })?
            .collect();

        for address in &addresses {
            if is_blocked_ip(blocked, &address.ip()) {
                return Err(refuse(host, address.ip()).into());
            }
        }

        let Some(first) = addresses.first() else {
            return Err(crate::response::DisplayError::new(format!(
                "'{host}' resolved to no address"
            ))
            .into());
        };

        pinned.push((host.clone(), first.ip()));
    }

    Ok(pinned)
}

fn with_idle_timeout<S>(
    stream: S,
    timeout: Duration,
) -> impl futures_util::Stream<Item = Result<bytes::Bytes, anyhow::Error>> + Send
where
    S: futures_util::Stream<Item = Result<bytes::Bytes, anyhow::Error>> + Send + Unpin + 'static,
{
    futures_util::stream::unfold(Some(stream), move |state| async move {
        let mut stream = state?;

        match tokio::time::timeout(timeout, stream.next()).await {
            Ok(Some(chunk)) => Some((chunk, Some(stream))),
            Ok(None) => None,
            Err(_) => Some((
                Err(crate::response::DisplayError::new(format!(
                    "the source sent no data for {} seconds",
                    timeout.as_secs()
                ))
                .into()),
                None,
            )),
        }
    })
}

pub struct RemoteImport {
    pub source_host: String,
    pub source_db: Option<String>,

    command: String,
    env: Vec<String>,
    extra_hosts: Vec<String>,
}

impl super::Instance {
    pub async fn prepare_remote_import(
        &self,
        url: &str,
        source_db: Option<&str>,
    ) -> anyhow::Result<RemoteImport> {
        let blocked = self
            .app_state
            .config
            .load()
            .api
            .remote_import_blocked_cidrs
            .clone();

        let database_type = self.data.read().await.database_type;
        let (command, env, hosts, source_db) = match database_type {
            DatabaseType::Postgres => {
                let url = parse_url(url, database_type)?;
                let hosts = url_hosts(&url);
                let source_db = checked_source_db(
                    source_db.map(str::to_string).or_else(|| url_database(&url)),
                )?;

                let (conninfo, password) = postgres_conninfo(&url, &hosts, source_db.as_deref())?;
                let quoted = crate::utils::shell_quote(&conninfo);

                let command = match &source_db {
                    Some(_) => format!("pg_dump --no-owner --no-privileges -d {quoted}"),
                    None => format!("pg_dumpall --no-owner --no-privileges -d {quoted}"),
                };

                (
                    command,
                    password
                        .map(|password| vec![format!("PGPASSWORD={password}")])
                        .unwrap_or_default(),
                    hosts,
                    source_db,
                )
            }
            DatabaseType::Mariadb => {
                let url = parse_url(url, database_type)?;
                let source_db = checked_source_db(
                    source_db.map(str::to_string).or_else(|| url_database(&url)),
                )?;

                let mut flags = format!(
                    "-h {} -P {}",
                    crate::utils::shell_quote(unbracket(url.host_str().unwrap_or_default())),
                    url.port().unwrap_or(3306)
                );
                if !url.username().is_empty() {
                    flags.push_str(&format!(
                        " -u {}",
                        crate::utils::shell_quote(&decode(url.username()))
                    ));
                }
                flags.push_str(mariadb_tls_flags(&url)?);

                let dump = match &source_db {
                    Some(source_db) => format!(
                        "mariadb-dump {flags} --single-transaction {}",
                        crate::utils::shell_quote(source_db)
                    ),
                    None => format!("mariadb-dump {flags} --single-transaction --all-databases"),
                };

                let command = format!(
                    "mariadb {flags} --connect-timeout={CONNECT_TIMEOUT} -e 'SELECT 1' > /dev/null && {dump}"
                );

                (
                    command,
                    url.password()
                        .map(|password| vec![format!("MYSQL_PWD={}", decode(password))])
                        .unwrap_or_default(),
                    url_hosts(&url),
                    source_db,
                )
            }
            DatabaseType::Mongodb => {
                if !url.starts_with("mongodb://") && !url.starts_with("mongodb+srv://") {
                    return Err(crate::response::DisplayError::new(
                        "connection string for mongodb must use the mongodb scheme",
                    )
                    .into());
                }

                let connection = ConnectionString::parse(url).map_err(|err| {
                    crate::response::DisplayError::new(format!("invalid connection string: {err}"))
                })?;

                let mut hosts: Vec<String> = match &connection.host_info {
                    HostInfo::HostIdentifiers(addresses) => addresses
                        .iter()
                        .filter_map(|address| match address {
                            ServerAddress::Tcp { host, .. } => Some(host.clone()),
                            _ => None,
                        })
                        .collect(),
                    HostInfo::DnsRecord(_) if blocked.is_empty() => Vec::new(),
                    _ => {
                        return Err(crate::response::DisplayError::new(
                            "mongodb+srv connection strings are not supported, list the hosts instead",
                        )
                        .into());
                    }
                };

                let source_db = checked_source_db(
                    source_db
                        .map(str::to_string)
                        .or_else(|| connection.default_database.clone()),
                )?;
                let select = match &source_db {
                    Some(source_db) => format!(" -d {}", crate::utils::shell_quote(source_db)),
                    None => String::new(),
                };

                let uri = if blocked.is_empty() {
                    url.to_string()
                } else {
                    hosts.truncate(1);
                    mongodb_direct_uri(url, &connection)?
                };

                let mut timeouts = String::new();
                if connection.connect_timeout.is_none() {
                    timeouts.push_str(&format!(" --dialTimeout={CONNECT_TIMEOUT}"));
                }
                if connection.server_selection_timeout.is_none() {
                    timeouts.push_str(&format!(" --serverSelectionTimeout={CONNECT_TIMEOUT}"));
                }

                (
                    format!(
                        "mongodump --uri={}{timeouts} --archive{select}",
                        crate::utils::shell_quote(&uri)
                    ),
                    Vec::new(),
                    hosts,
                    source_db,
                )
            }
            DatabaseType::Redis | DatabaseType::Clickhouse => {
                return Err(crate::response::DisplayError::new(format!(
                    "remote imports are not supported for {}",
                    database_type.to_str()
                ))
                .into());
            }
        };

        let pinned = vetted_hosts(&hosts, &blocked).await?;

        Ok(RemoteImport {
            source_host: hosts.join(","),
            source_db,
            command,
            env,
            extra_hosts: pinned
                .into_iter()
                .map(|(host, ip)| format!("{host}:{ip}"))
                .collect(),
        })
    }

    pub async fn run_remote_import(
        &self,
        import: RemoteImport,
        db: Option<&str>,
        wipe: bool,
        bytes_processed: Arc<AtomicU64>,
    ) -> anyhow::Result<()> {
        let _active = self.app_state.instance_manager.track_transfer();
        let import_lock = self.queue_import(db).await;

        let stream = self
            .app_state
            .container_executor
            .run_networked_container(
                self,
                NetworkedContainerOptions::new(vec![
                    "sh".to_string(),
                    "-c".to_string(),
                    import.command,
                ])
                .with_env(import.env)
                .with_extra_hosts(import.extra_hosts),
            )
            .await?;

        let mut reader = tokio_util::io::StreamReader::new(
            with_idle_timeout(stream, IDLE_TIMEOUT)
                .boxed()
                .inspect_ok(move |chunk| {
                    bytes_processed
                        .fetch_add(chunk.len() as u64, std::sync::atomic::Ordering::Relaxed);
                })
                .map_err(std::io::Error::other),
        );

        self.import_inner(
            db,
            import.source_db.as_deref(),
            wipe,
            import_lock,
            &mut reader,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn parse_conninfo(conninfo: &str) -> HashMap<String, String> {
        let mut params = HashMap::new();
        let mut chars = conninfo.chars().peekable();

        while chars.peek().is_some() {
            let key: String = chars.by_ref().take_while(|c| *c != '=').collect();
            assert_eq!(chars.next(), Some('\''), "unquoted value in {conninfo}");

            let mut value = String::new();
            loop {
                match chars.next().unwrap() {
                    '\'' => break,
                    '\\' => value.push(chars.next().unwrap()),
                    c => value.push(c),
                }
            }
            assert!(matches!(chars.next(), None | Some(' ')), "{conninfo}");

            params.insert(key.trim().to_string(), value);
        }

        params
    }

    fn conninfo(
        url: &str,
        source_db: Option<&str>,
    ) -> anyhow::Result<(HashMap<String, String>, Option<String>)> {
        let url = parse_url(url, DatabaseType::Postgres)?;
        let (conninfo, password) = postgres_conninfo(&url, &url_hosts(&url), source_db)?;

        Ok((parse_conninfo(&conninfo), password))
    }

    fn param(url: &str, key: &str) -> Option<String> {
        conninfo(url, None).unwrap().0.remove(key)
    }

    fn tls_flags(query: &str) -> anyhow::Result<&'static str> {
        let url = parse_url(
            &format!("mysql://user:pw@example.com/app{query}"),
            DatabaseType::Mariadb,
        )?;

        mariadb_tls_flags(&url)
    }

    fn direct_uri(url: &str) -> anyhow::Result<String> {
        mongodb_direct_uri(url, &ConnectionString::parse(url).unwrap())
    }

    // postgres_conninfo

    #[test]
    fn conninfo_host_is_the_vetted_hosts() {
        for (url, host) in [
            ("postgres://user@example.com/app", "example.com"),
            (
                "postgres://user@a.example,b.example/app",
                "a.example,b.example",
            ),
            ("postgres://user@[2001:db8::1]:5433/app", "2001:db8::1"),
        ] {
            assert_eq!(param(url, "host").as_deref(), Some(host), "{url}");
        }
    }

    #[test]
    fn conninfo_ignores_host_smuggled_behind_at_sign_in_query() {
        let (params, _) = conninfo(
            "postgres://example.com?application_name=a:b@10.0.0.5:5432/postgres?user=postgres",
            None,
        )
        .unwrap();
        assert_eq!(params.get("host").unwrap(), "example.com");
        assert!(!params.contains_key("hostaddr"));

        if let Ok((params, _)) = conninfo(
            "postgres://1.1.1.1?x@10.0.0.5:5432/app?user=app&password=pw",
            None,
        ) {
            assert_eq!(params.get("host").unwrap(), "1.1.1.1");
            assert!(!params.contains_key("hostaddr"));
        }
    }

    #[test]
    fn conninfo_refuses_redirecting_and_unknown_keys() {
        for key in [
            "host",
            "hostaddr",
            "service",
            "servicefile",
            "passfile",
            "dbname",
            "%68ost",
            "host%61ddr",
            "servic%65",
            "not_a_libpq_key",
        ] {
            let url = format!("postgres://user@example.com/app?{key}=10.0.0.5");
            assert!(conninfo(&url, None).is_err(), "{key}");
        }
    }

    #[test]
    fn conninfo_values_cannot_break_out_of_quotes() {
        for (encoded, decoded) in [
            ("x%27%20host=%2710.0.0.5", "x' host='10.0.0.5"),
            ("x%5C%27%20host=%2710.0.0.5", "x\\' host='10.0.0.5"),
            ("x%5C", "x\\"),
            ("x%20host=10.0.0.5", "x host=10.0.0.5"),
        ] {
            let url = format!("postgres://user@example.com/app?application_name={encoded}");
            let (params, _) = conninfo(&url, Some(decoded)).unwrap();

            assert_eq!(params.get("application_name").unwrap(), decoded);
            assert_eq!(params.get("dbname").unwrap(), decoded);
            assert_eq!(params.get("host").unwrap(), "example.com");
        }

        let url = "postgres://x%27%20host%3D%2710.0.0.5@example.com/app";
        assert_eq!(param(url, "user").unwrap(), "x' host='10.0.0.5");
        assert_eq!(param(url, "host").unwrap(), "example.com");
    }

    #[test]
    fn conninfo_returns_password_separately() {
        for (url, expected) in [
            ("postgres://user:s%40cret@example.com/app", Some("s@cret")),
            (
                "postgres://user:other@example.com/app?password=s%40cret",
                Some("s@cret"),
            ),
            ("postgres://user@example.com/app", None),
        ] {
            let (params, password) = conninfo(url, None).unwrap();

            assert_eq!(password.as_deref(), expected, "{url}");
            assert!(!params.contains_key("password"), "{url}");
            assert!(
                !params
                    .values()
                    .any(|v| v.contains("cret") || v.contains("other")),
                "{url}"
            );
        }
    }

    #[test]
    fn conninfo_keeps_plus_literal() {
        let (params, password) = conninfo(
            "postgres://user@example.com/app?application_name=a+b&password=c+d",
            None,
        )
        .unwrap();

        assert_eq!(params.get("application_name").unwrap(), "a+b");
        assert_eq!(password.as_deref(), Some("c+d"));
    }

    #[test]
    fn conninfo_dbname_comes_only_from_source_db() {
        let url = "postgres://user@example.com/from_url";

        assert_eq!(param(url, "dbname"), None);
        assert_eq!(
            conninfo(url, Some("source")).unwrap().0.get("dbname"),
            Some(&"source".to_string())
        );
    }

    #[test]
    fn conninfo_applies_defaults_and_aliases() {
        for (query, key, expected) in [
            ("", "connect_timeout", "10"),
            ("?connect_timeout=3", "connect_timeout", "3"),
            ("?ssl=true", "sslmode", "require"),
        ] {
            let url = format!("postgres://user@example.com/app{query}");
            assert_eq!(param(&url, key).as_deref(), Some(expected), "{query}");
        }
    }

    #[test]
    fn conninfo_port_applies_to_last_host_only() {
        for (hosts, port) in [
            ("a.example:5433", "5433"),
            ("a.example,b.example:5433", ",5433"),
        ] {
            let url = format!("postgres://user@{hosts}/app");
            assert_eq!(param(&url, "port").as_deref(), Some(port), "{hosts}");
        }
    }

    // mariadb_tls_flags

    #[test]
    fn tls_flags_match_requested_mode() {
        for (query, expected) in [
            ("", ""),
            ("?ssl-mode=DISABLED", ""),
            ("?sslmode=disable", ""),
            ("?ssl=false", ""),
            ("?ssl=0", ""),
            ("?ssl-mode=REQUIRED", " --ssl"),
            ("?ssl-mode=preferred", " --ssl"),
            ("?ssl=true", " --ssl"),
            ("?ssl=1", " --ssl"),
            ("?ssl=", " --ssl"),
            ("?ssl-mode=VERIFY_CA", " --ssl --ssl-verify-server-cert"),
            (
                "?ssl-mode=verify_identity",
                " --ssl --ssl-verify-server-cert",
            ),
            ("?sslmode=verify-ca", " --ssl --ssl-verify-server-cert"),
            ("?sslmode=Verify-Full", " --ssl --ssl-verify-server-cert"),
        ] {
            assert_eq!(tls_flags(query).unwrap(), expected, "{query}");
        }
    }

    #[test]
    fn tls_flags_refuse_unknown_values() {
        for query in ["?ssl-mode=VERIFY", "?ssl=yess", "?ssl=true&sslmode=bogus"] {
            assert!(tls_flags(query).is_err(), "{query}");
        }
    }

    #[test]
    fn tls_flags_strictest_wins_in_either_order() {
        for (a, b, expected) in [
            ("ssl=false", "ssl-mode=REQUIRED", " --ssl"),
            (
                "ssl=true",
                "ssl-mode=VERIFY_CA",
                " --ssl --ssl-verify-server-cert",
            ),
            (
                "ssl-mode=DISABLED",
                "sslmode=verify-full",
                " --ssl --ssl-verify-server-cert",
            ),
        ] {
            assert_eq!(tls_flags(&format!("?{a}&{b}")).unwrap(), expected);
            assert_eq!(tls_flags(&format!("?{b}&{a}")).unwrap(), expected);
        }
    }

    // mongodb_direct_uri

    #[test]
    fn direct_uri_only_adds_direct_connection() {
        for url in [
            "mongodb://example.com",
            "mongodb://example.com:27018/",
            "mongodb://example.com/app",
            "mongodb://example.com/?",
            "mongodb://example.com/app?",
            "mongodb://example.com?replicaSet=rs0",
            "mongodb://us%40er:p%2Fw@example.com/app?replicaSet=rs0&authSource=admin",
            "mongodb://example.com/app?appName=a%40b",
        ] {
            let mut expected = ConnectionString::parse(url).unwrap();
            expected.direct_connection = Some(true);

            let direct = ConnectionString::parse(direct_uri(url).unwrap()).unwrap();
            assert_eq!(direct, expected, "{url}");
        }
    }

    #[test]
    fn direct_uri_keeps_explicit_direct_connection() {
        for url in [
            "mongodb://example.com/app?directConnection=true",
            "mongodb://example.com/app?directconnection=true&replicaSet=rs0",
        ] {
            assert_eq!(direct_uri(url).unwrap(), url);
        }
    }

    #[test]
    fn direct_uri_dials_only_the_first_host() {
        let direct = direct_uri("mongodb://u:p@a.example:27018,b.example/app?replicaSet=rs0");
        let expected = "mongodb://u:p@a.example:27018/app?replicaSet=rs0&directConnection=true";
        assert_eq!(direct.unwrap(), expected);
    }

    #[test]
    fn direct_uri_refuses_unvetted_topologies() {
        for url in [
            "mongodb://example.com/app?directConnection=false",
            "mongodb://example.com/app?appName=a@10.0.0.5",
        ] {
            assert!(direct_uri(url).is_err(), "{url}");
        }
    }
}
