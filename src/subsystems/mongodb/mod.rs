use crate::{
    config::Config,
    instance::{
        Credentials, DatabaseType, identifier::UserIdentifier, manager::DatabaseRouteManager,
        socket,
    },
    subsystems::status::SubsystemConnections,
    tls::{MaybeKtlsStream, ReloadableAcceptor},
    utils::bad,
};
use bson::doc;
use protocol::{
    OP_MSG, OP_QUERY, binary, hello_doc, op_msg_doc, read_message, sasl_error, sasl_start_reply,
    write_op_msg, write_op_reply,
};
use scram::Scram;
use std::{net::SocketAddr, path::Path, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncWrite, copy_bidirectional},
    net::{TcpListener, TcpStream},
};

mod protocol;
mod scram;

enum Conn {
    Plain(TcpStream),
    Tls(MaybeKtlsStream),
}

pub async fn run(
    config: Arc<Config>,
    status: Arc<SubsystemConnections>,
    routes: Arc<DatabaseRouteManager>,
) -> anyhow::Result<()> {
    let tls = config.load().mongodb.tls.clone();
    let acceptor = if tls.enabled {
        Some(crate::tls::build_acceptor(&tls, &[]).await?)
    } else {
        None
    };
    if let Some(acceptor) = &acceptor {
        let config = Arc::clone(&config);
        acceptor.spawn_reloader("mongodb", move || {
            let config = config.load();
            (
                config.mongodb.tls.cert.clone(),
                config.mongodb.tls.key.clone(),
            )
        });
    }
    let bind = config.load().mongodb.bind;

    let listener = TcpListener::bind(bind).await?;
    crate::net::apply_socket_congestion_control(&listener, &config);
    status.mark_running();
    tracing::info!(
        "mongodb listening on {bind} (client TLS: {})",
        acceptor.as_ref().map_or("off", ReloadableAcceptor::mode)
    );

    crate::utils::accept_loop(&listener, "mongodb", |tcp, peer| {
        let status = Arc::clone(&status);
        let routes = Arc::clone(&routes);
        let acceptor = acceptor.clone();
        async move { handle(tcp, status, routes, acceptor, peer).await }
    })
    .await
}

async fn handle(
    tcp: TcpStream,
    status: Arc<SubsystemConnections>,
    routes: Arc<DatabaseRouteManager>,
    acceptor: Option<ReloadableAcceptor>,
    peer: SocketAddr,
) -> std::io::Result<()> {
    match negotiate(tcp, &acceptor).await? {
        Conn::Plain(s) => {
            tracing::debug!(%peer, "connection (plain)");
            session(s, &status, &routes, peer).await
        }
        Conn::Tls(s) => {
            tracing::debug!(%peer, "connection (tls)");
            session(s, &status, &routes, peer).await
        }
    }
}

async fn negotiate(tcp: TcpStream, acceptor: &Option<ReloadableAcceptor>) -> std::io::Result<Conn> {
    let mut b = [0; 1];
    let n = crate::utils::handshake_step(tcp.peek(&mut b)).await?;
    match acceptor {
        Some(acc) if n == 1 && b[0] == 0x16 => Ok(Conn::Tls(
            crate::utils::handshake_step(acc.accept(tcp)).await?,
        )),
        _ => Ok(Conn::Plain(tcp)),
    }
}

async fn session<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    status: &Arc<SubsystemConnections>,
    routes: &DatabaseRouteManager,
    peer: SocketAddr,
) -> std::io::Result<()> {
    let mut scram: Option<(Scram, Option<Credentials>)> = None;

    let (st, mut backend, creds) = loop {
        let (reqid, opcode, body) = read_message(&mut stream).await?;

        if opcode == OP_QUERY {
            write_op_reply(&mut stream, reqid, &hello_doc()).await?;
            continue;
        }
        if opcode != OP_MSG {
            return Err(bad("unsupported opcode"));
        }
        let msg = op_msg_doc(&body).ok_or_else(|| bad("bad OP_MSG"))?;
        let cmd = msg.keys().next().ok_or_else(|| bad("empty command"))?;

        match cmd.as_str() {
            "ismaster" | "isMaster" | "hello" => {
                write_op_msg(&mut stream, reqid, &hello_doc()).await?;
            }
            "saslStart" => {
                let payload = msg
                    .get_binary_generic("payload")
                    .map_err(|_| bad("no payload"))?;
                let db = msg.get_str("$db").unwrap_or_default().to_string();
                let client_first = String::from_utf8_lossy(payload).into_owned();
                let (bare, cnonce, user) = scram::parse_client_first(&client_first)
                    .ok_or_else(|| bad("bad client-first"))?;
                tracing::debug!(%peer, ?user, database = ?db, "saslStart received");

                let creds = user
                    .parse::<UserIdentifier>()
                    .ok()
                    .and_then(|id| routes.find(DatabaseType::Mongodb, &id));
                let Some(creds) = creds else {
                    tracing::debug!(%peer, ?user, "rejected: no credential for user");
                    let (st, server_first) = Scram::start(
                        &crate::utils::generate_password(),
                        Path::new(""),
                        bare,
                        &cnonce,
                        user,
                        db,
                    );
                    write_op_msg(&mut stream, reqid, &sasl_start_reply(&server_first)).await?;
                    scram = Some((st, None));
                    continue;
                };

                if let Some(state) = creds.instance.locked_state() {
                    tracing::debug!(
                        %peer,
                        instance = %creds.instance.uuid,
                        state = %state,
                        "rejected: instance locked"
                    );
                    write_op_msg(&mut stream, reqid, &sasl_error("database is locked")).await?;
                    return Ok(());
                }
                if let Some(state) = creds.instance.write_locked_state() {
                    tracing::debug!(
                        %peer,
                        instance = %creds.instance.uuid,
                        state = %state,
                        "rejected: instance write locked"
                    );
                    write_op_msg(&mut stream, reqid, &sasl_error("database is write locked"))
                        .await?;
                    return Ok(());
                }

                if let Err(err) = creds.instance.verify_mongodb_auth().await {
                    tracing::error!(
                        %peer,
                        instance = %creds.instance.uuid,
                        "rejected: {err}"
                    );
                    write_op_msg(
                        &mut stream,
                        reqid,
                        &sasl_error("backend authorization not verified"),
                    )
                    .await?;
                    return Ok(());
                }

                let (st, server_first) = Scram::start(
                    &creds.password,
                    &creds.instance.get_socket_path().await,
                    bare,
                    &cnonce,
                    user,
                    db,
                );

                write_op_msg(&mut stream, reqid, &sasl_start_reply(&server_first)).await?;

                scram = Some((st, Some(creds)));
            }
            "saslContinue" => {
                let (st, creds) = scram
                    .take()
                    .ok_or_else(|| bad("saslContinue before saslStart"))?;
                let payload = msg
                    .get_binary_generic("payload")
                    .map_err(|_| bad("no payload"))?;
                let client_final = String::from_utf8_lossy(payload).into_owned();
                let (Some(server_final), Some(creds)) = (st.verify(&client_final), creds) else {
                    write_op_msg(&mut stream, reqid, &sasl_error("authentication failed")).await?;
                    return Ok(());
                };

                // the backend answers before the client is told it is in, an offline instance
                // would otherwise reach the client as a dropped connection instead of an error
                let mut backend = match socket::connect(&st.socket).await {
                    Ok(backend) => backend,
                    Err(err) => {
                        write_op_msg(&mut stream, reqid, &sasl_error("database is offline"))
                            .await?;
                        tracing::debug!(%peer, "rejected: backend unreachable: {err}");
                        return Ok(());
                    }
                };
                if let Err(err) = scram::backend_auth(&mut backend, &st.user, &st.password).await {
                    write_op_msg(
                        &mut stream,
                        reqid,
                        &sasl_error("backend refused authentication"),
                    )
                    .await?;
                    tracing::debug!(%peer, "rejected: backend refused authentication: {err}");
                    return Ok(());
                }

                let reply = doc! {
                    "conversationId": 1,
                    "done": true,
                    "payload": binary(server_final.as_bytes()),
                    "ok": 1.0,
                };
                write_op_msg(&mut stream, reqid, &reply).await?;
                break (st, backend, creds);
            }
            _ => {
                write_op_msg(&mut stream, reqid, &doc! { "ok": 1.0 }).await?;
            }
        }
    };

    tracing::info!(%peer, user = %st.user, database = ?st.db, "client authenticated");
    tracing::debug!(%peer, "backend ready, relaying");

    let _guard = st
        .user
        .parse::<UserIdentifier>()
        .ok()
        .map(|id| status.connect(id, Some(st.db.to_string()).filter(|s| !s.is_empty())));
    let (c2b, b2c) = tokio::select! {
        biased;
        _ = creds.revoked.cancelled() => {
            tracing::info!(%peer, "closed: credentials revoked");
            return Ok(());
        }
        copied = copy_bidirectional(&mut stream, &mut backend) => copied?,
        _ = creds.instance.write_locked() => {
            tracing::info!(%peer, "closed: instance write locked");
            return Ok(());
        }
    };
    tracing::debug!(%peer, "closed (c->b {c2b} B, b->c {b2c} B)");

    Ok(())
}
