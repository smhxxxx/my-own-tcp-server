use std::{collections::HashSet, io, str::FromStr, sync::Arc};
use rustls::ServerConfig;
use crate::runtime::{AsyncProtocol, net::{AsyncConnectionFuture, AsyncTcpStream}};

pub struct Imap {
    config: Arc<ServerConfig>,
    login_service: for<'a> fn(&'a mut ImapSession) -> AsyncConnectionFuture<'a, io::Result<usize>>,
    capability: HashSet<CommandName>
}

impl Imap {
    pub fn new(
        config: Arc<ServerConfig>,
        login_service: for<'a> fn(&'a mut ImapSession) -> AsyncConnectionFuture<'a, io::Result<usize>>,
    ) -> Self
    {
        Self {
            config,
            login_service,
            capability: HashSet::new()
        }
    }
}

impl AsyncProtocol for Imap {

    fn handle_async_connection(&self, mut stream: AsyncTcpStream)
    -> AsyncConnectionFuture<'_, io::Result<usize>>
    {
        Box::pin(async move {
            stream.write_all( b"* OK IMAP4rev1 ready\r\n" ).await?;

            let mut session: ImapSession = ImapSession::new();
            let mut line_buf = String::new();

            loop {
                line_buf.clear();
                if stream.read_line(&mut line_buf).await? == 0 {break}

                if let Some(command) = Command::parse(&line_buf) {
                    match command.name() {
                        CommandName::Capability => {
                            stream.write_all( b"* CAPABILITY IMAP4rev1" ).await?;
                            stream.write_all(
                                format!("{} OK CAPABILITY completed", command.tag).as_bytes()
                            ).await?;
                        },
                        CommandName::Noop => {},
                        CommandName::Logout => {},
                        CommandName::StartTls => {},
                        CommandName::Authenticate => {},
                        CommandName::Login => {},
                        CommandName::Select => {},
                        CommandName::Examine => {},
                        CommandName::Create => {},
                        CommandName::Delete => {},
                        CommandName::Rename => {},
                        CommandName::Subscribe => {},
                        CommandName::Unsubscribe => {},
                        CommandName::List => {},
                        CommandName::Lsub => {},
                        CommandName::Status => {},
                        CommandName::Append => {},
                        CommandName::Check => {},
                        CommandName::Close => {},
                        CommandName::Expunge => {},
                        CommandName::Search => {},
                        CommandName::Fetch => {},
                        CommandName::Store => {},
                        CommandName::Copy => {},
                        CommandName::Uid => {},
                        CommandName::Idle => {},
                        CommandName::Namespace => {},
                        CommandName::Unselect => {},
                        CommandName::Move => {},
                        CommandName::Enable => {},
                        CommandName::Id => {},
                    }
                }else {
                    stream.write_all(b"* BAD Invalid command line").await?;
                }
            }

            Ok(1)
        })
    }
}

pub struct ImapSession {
    logged_in_as : Option<String>
}

impl ImapSession {
    fn new() -> Self {
        Self {
            logged_in_as: None
        }
    }
}

struct Command {
    tag: String,
    name: CommandName,
    args: String
}

impl Command {
    pub fn parse(line: &str) -> Option<Self> {
        let line = line.trim_end_matches(|t| t == '\r' || t == '\n');
        let (tag, rest) = line.split_once(' ')?;
        let (name, args) = rest.split_once(' ').unwrap_or((rest, ""));

        if let Ok(name) = CommandName::from_str(name)
            && !tag.is_empty()
        {
            return Some(Self {
                tag: tag.to_string(),
                name: name,
                args: args.to_string(),
            })
        }else {
            return None;
        }
    }

    pub fn tag(&self) -> &str {
        self.tag.as_str()
    }
    pub fn name(&self) -> CommandName {
        self.name
    }
    pub fn args(&self) -> &str {
        self.args.as_str()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CommandName {
    Capability, Noop, Logout, StartTls, Authenticate,
    Login, Select, Examine, Create, Delete,
    Rename, Subscribe, Unsubscribe, List, Lsub,
    Status, Append, Check, Close, Expunge,
    Search, Fetch, Store, Copy, Uid,
    Idle, Namespace, Unselect, Move, Enable, Id
}

impl FromStr for CommandName {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "CAPABILITY" => Ok(Self::Capability),
            "NOOP" => Ok(Self::Noop),
            "LOGOUT" => Ok(Self::Logout),
            "STARTTLS" => Ok(Self::StartTls),
            "AUTHENTICATE" => Ok(Self::Authenticate),
            "LOGIN" => Ok(Self::Login),
            "SELECT" => Ok(Self::Select),
            "EXAMINE" => Ok(Self::Examine),
            "CREATE" => Ok(Self::Create),
            "DELETE" => Ok(Self::Delete),
            "RENAME" => Ok(Self::Rename),
            "SUBSCRIBE" => Ok(Self::Subscribe),
            "UNSUBSCRIBE" => Ok(Self::Unsubscribe),
            "LIST" => Ok(Self::List),
            "LSUB" => Ok(Self::Lsub),
            "STATUS" => Ok(Self::Status),
            "APPEND" => Ok(Self::Append),
            "CHECK" => Ok(Self::Check),
            "CLOSE" => Ok(Self::Close),
            "EXPUNGE" => Ok(Self::Expunge),
            "SEARCH" => Ok(Self::Search),
            "FETCH" => Ok(Self::Fetch),
            "STORE" => Ok(Self::Store),
            "COPY" => Ok(Self::Copy),
            "UID" => Ok(Self::Uid),
            "IDLE" => Ok(Self::Idle),
            "NAMESPACE" => Ok(Self::Namespace),
            "UNSELECT" => Ok(Self::Unselect),
            "MOVE" => Ok(Self::Move),
            "ENABLE" => Ok(Self::Enable),
            "ID" => Ok(Self::Id),
            _ => Err(())
        }
    }
}
