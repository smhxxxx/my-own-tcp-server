use std::{fmt, io, ops::RangeInclusive, str::FromStr, sync::Arc};
use rustls::ServerConfig;
use crate::runtime::{AsyncProtocol, net::{AsyncConnectionFuture, AsyncTcpStream}};


pub type ImapService<T> = for<'a> fn(&'a mut ImapSession, args:&Vec<Vec<u8>>)
-> AsyncConnectionFuture<'a, io::Result<T>>;

const FLAGS: &str = "\\Answered \\Flagged \\Deleted \\Seen \\Draft";
const STATUS_ITEMS: [&str; 5] = ["MESSAGES", "RECENT", "UIDNEXT", "UIDVALIDITY", "UNSEEN"];
const FETCH_ITEMS: [&str; 12] = [
    "UID", "FLAGS", "RFC822.SIZE", "RFC822", "RFC822.HEADER", "RFC822.TEXT",
    "BODY[]", "BODY.PEEK[]", "BODY[HEADER]", "BODY.PEEK[HEADER]", "BODY[TEXT]", "BODY.PEEK[TEXT]",
];

pub struct Imap {
    config: Arc<ServerConfig>,
    login_service: ImapService<bool>,
    logout_service: ImapService<bool>,
    mail_count_service: ImapService<usize>,
    list_service: ImapService<Vec<String>>,
    unseen_count_service: ImapService<usize>,
    uid_validity_service: ImapService<u32>,
    uid_next_service: ImapService<u32>,
    uid_list_service: ImapService<Vec<u32>>,
    flags_service: ImapService<Vec<String>>,
    message_service: ImapService<Vec<u8>>,
    capability: Vec<CommandName>,
}

impl Imap {
    pub fn new(
        config: Arc<ServerConfig>,
        login_service: ImapService<bool>,
        logout_service: ImapService<bool>,
        mail_count_service: ImapService<usize>,
        list_service: ImapService<Vec<String>>,
        unseen_count_service: ImapService<usize>,
        uid_validity_service: ImapService<u32>,
        uid_next_service: ImapService<u32>,
        uid_list_service: ImapService<Vec<u32>>,
        flags_service: ImapService<Vec<String>>,
        message_service: ImapService<Vec<u8>>,
    ) -> Self
    {
        Self {
            config,
            login_service, logout_service,
            mail_count_service,
            list_service,
            unseen_count_service, uid_validity_service, uid_next_service,
            uid_list_service, flags_service, message_service,
            capability: Vec::new(),
        }
    }

    fn capability_line(&self) -> String {
        let mut capabilities = vec!["IMAP4rev1".to_string()];
        capabilities.extend(self.capability.iter().map(|c| c.to_string()));
        capabilities.join(" ")
    }

    async fn login(&self, session: &mut ImapSession, command: &Command) -> Result<String, String> {
        let tag = command.tag();
        ensure(command.args().len() == 2, tag, "Missing arguments")?;

        match (self.login_service)(session, command.args()).await {
            Ok(true) => {
                session.logged_in_as = Some(String::from_utf8_lossy(&command.args()[0]).into_owned());
                Ok(format!("{tag} OK Logged in\r\n"))
            },
            Ok(false) => Err(format!("{tag} NO [AUTHENTICATIONFAILED] Authentication failed\r\n")),
            Err(_e) => Err(format!("{tag} NO [UNAVAILABLE] Auth server error\r\n")),
        }
    }

    async fn select(&self, session: &mut ImapSession, command: &Command) -> Result<String, String> {
        let (tag, args) = (command.tag(), command.args());
        ensure(session.logged_in_as.is_some(), tag, "Not authenticated")?;
        ensure(args.len() == 1, tag, "Missing arguments")?;

        session.selected = None;

        let fail = |e: io::Error| mailbox_error(tag, "SELECT", e);
        let exists = (self.mail_count_service)(session, args).await.map_err(fail)?;
        let uid_validity = (self.uid_validity_service)(session, args).await.map_err(fail)?;
        let uid_next = (self.uid_next_service)(session, args).await.map_err(fail)?;

        session.selected = Some(String::from_utf8_lossy(&args[0]).into_owned());

        Ok(format!(
            "* FLAGS ({FLAGS})\r\n\
             * {exists} EXISTS\r\n\
             * 0 RECENT\r\n\
             * OK [PERMANENTFLAGS ({FLAGS})] Limited\r\n\
             * OK [UIDVALIDITY {uid_validity}] UIDs valid\r\n\
             * OK [UIDNEXT {uid_next}] Predicted next UID\r\n\
             {tag} OK [READ-WRITE] SELECT completed\r\n"
        ))
    }

    async fn list(&self, session: &mut ImapSession, command: &Command) -> Result<String, String> {
        let (tag, args) = (command.tag(), command.args());
        ensure(session.logged_in_as.is_some(), tag, "Not authenticated")?;
        ensure(args.len() == 2, tag, "Missing arguments")?;

        let mailboxes = (self.list_service)(session, args).await
            .map_err(|_e| format!("{tag} NO LIST failed\r\n"))?;

        let lines: String = mailboxes.iter()
            .map(|name| format!("* LIST () \"/\" {}\r\n", quote(name)))
            .collect();

        Ok(format!("{lines}{tag} OK LIST completed\r\n"))
    }

    async fn status(&self, session: &mut ImapSession, command: &Command) -> Result<String, String> {
        let (tag, args) = (command.tag(), command.args());
        ensure(session.logged_in_as.is_some(), tag, "Not authenticated")?;
        ensure(args.len() >= 2, tag, "Missing arguments")?;

        let items = paren_items(&args[1..]);
        ensure(
            !items.is_empty() && items.iter().all(|i| STATUS_ITEMS.contains(&i.as_str())),
            tag, "Invalid status items"
        )?;

        let fail = |e: io::Error| mailbox_error(tag, "STATUS", e);
        let mut values = Vec::new();
        for item in &items {
            let value = match item.as_str() {
                "MESSAGES" => (self.mail_count_service)(session, args).await.map_err(fail)? as u64,
                "RECENT" => 0,
                "UIDNEXT" => (self.uid_next_service)(session, args).await.map_err(fail)? as u64,
                "UIDVALIDITY" => (self.uid_validity_service)(session, args).await.map_err(fail)? as u64,
                "UNSEEN" => (self.unseen_count_service)(session, args).await.map_err(fail)? as u64,
                _ => unreachable!(),
            };
            values.push(format!("{item} {value}"));
        }

        let mailbox = quote(&String::from_utf8_lossy(&args[0]));
        Ok(format!("* STATUS {mailbox} ({})\r\n{tag} OK STATUS completed\r\n", values.join(" ")))
    }

    async fn fetch(&self, session: &mut ImapSession, command: &Command) -> Result<Vec<u8>, String> {
        let (tag, args) = (command.tag(), command.args());
        let cmd = if command.by_uid() {"UID FETCH"} else {"FETCH"};
        ensure(session.selected.is_some(), tag, "No mailbox selected")?;
        ensure(args.len() >= 2, tag, "Missing arguments")?;

        let items = paren_items(&args[1..]);
        ensure(
            !items.is_empty() && items.iter().all(|i| FETCH_ITEMS.contains(&i.as_str())),
            tag, "Invalid fetch items"
        )?;

        let uids = (self.uid_list_service)(session, &Vec::new()).await
            .map_err(|_e| format!("{tag} NO {cmd} failed\r\n"))?;
        let targets = target_sequences(&uids, &args[0], command.by_uid())
            .ok_or(format!("{tag} BAD Invalid sequence set\r\n"))?;

        let mut response = Vec::new();
        for seq in targets {
            match self.fetch_message(session, &items, seq, uids[seq - 1], command.by_uid()).await {
                Ok(line) => response.extend(line),
                Err(_e) => {
                    response.extend(format!("{tag} NO {cmd} failed\r\n").into_bytes());
                    return Ok(response);
                }
            }
        }

        response.extend(format!("{tag} OK {cmd} completed\r\n").into_bytes());
        Ok(response)
    }

    async fn fetch_message(
        &self, session: &mut ImapSession, items: &[String], seq: usize, uid: u32, by_uid: bool
    ) -> io::Result<Vec<u8>>
    {
        let uid_arg = vec![uid.to_string().into_bytes()];

        let flags = match items.iter().any(|i| i == "FLAGS") {
            true => (self.flags_service)(session, &uid_arg).await?,
            false => Vec::new(),
        };
        let message = match items.iter().any(|i| i != "UID" && i != "FLAGS") {
            true => (self.message_service)(session, &uid_arg).await?,
            false => Vec::new(),
        };

        let mut parts: Vec<Vec<u8>> = Vec::new();
        if by_uid && !items.iter().any(|i| i == "UID") {
            parts.push(fetch_item("UID", uid, &flags, &message));
        }
        for item in items {
            parts.push(fetch_item(item, uid, &flags, &message));
        }

        Ok([format!("* {seq} FETCH (").into_bytes(), parts.join(&b' '), b")\r\n".to_vec()].concat())
    }
}

fn target_sequences(uids: &[u32], sequence_set: &[u8], by_uid: bool) -> Option<Vec<usize>> {
    let max = if by_uid { uids.last().copied().unwrap_or(0) } else { uids.len() as u32 };
    let ranges = parse_sequence_set(&String::from_utf8_lossy(sequence_set), max)?;

    let targets = (1..=uids.len())
        .filter(|&seq| {
            let number = if by_uid { uids[seq - 1] } else { seq as u32 };
            ranges.iter().any(|r| r.contains(&number))
        })
        .collect();
    Some(targets)
}

fn fetch_item(item: &str, uid: u32, flags: &[String], message: &[u8]) -> Vec<u8> {
    let (header, text) = split_header(message);

    match item {
        "UID" => format!("UID {uid}").into_bytes(),
        "FLAGS" => format!("FLAGS ({})", flags.join(" ")).into_bytes(),
        "RFC822.SIZE" => format!("RFC822.SIZE {}", message.len()).into_bytes(),
        "RFC822" => literal("RFC822", message),
        "RFC822.HEADER" => literal("RFC822.HEADER", header),
        "RFC822.TEXT" => literal("RFC822.TEXT", text),
        "BODY[]" | "BODY.PEEK[]" => literal("BODY[]", message),
        "BODY[HEADER]" | "BODY.PEEK[HEADER]" => literal("BODY[HEADER]", header),
        "BODY[TEXT]" | "BODY.PEEK[TEXT]" => literal("BODY[TEXT]", text),
        _ => unreachable!(),
    }
}

fn split_header(message: &[u8]) -> (&[u8], &[u8]) {
    let header_end = message.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| p + 4)
        .unwrap_or(message.len());
    message.split_at(header_end)
}

impl AsyncProtocol for Imap {

    fn handle_async_connection(&self, mut stream: AsyncTcpStream)
    -> AsyncConnectionFuture<'_, io::Result<usize>>
    {
        Box::pin(async move {
            stream.start_tls(Arc::clone(&self.config)).await?;
            stream.write_all( b"* OK IMAP4rev1 ready\r\n" ).await?;

            let mut session: ImapSession = ImapSession::new();
            let mut line_buf = String::new();

            loop {
                line_buf.clear();
                if stream.read_line(&mut line_buf).await? == 0 {break}

                let command = match Command::parse(&line_buf) {
                    Ok(command) => command,
                    Err(_e) => {
                        stream.write_all(b"* BAD Invalid command line\r\n").await?;
                        continue;
                    }
                };
                let tag = command.tag();

                let response: Vec<u8> = match command.name() {
                    CommandName::Capability => {
                        format!("* CAPABILITY {}\r\n{tag} OK CAPABILITY completed\r\n", self.capability_line())
                            .into_bytes()
                    },
                    CommandName::Noop => {
                        let mut exists = String::new();
                        if session.logged_in_as.is_some() {
                            let mail_cnt = (self.mail_count_service)(&mut session, command.args()).await?;
                            exists = format!("* {mail_cnt} EXISTS\r\n");
                        }
                        format!("{exists}{tag} OK NOOP completed\r\n").into_bytes()
                    },
                    CommandName::Logout => {
                        (self.logout_service)(&mut session, command.args()).await?;
                        stream.write_all( format!("* BYE Logging out\r\n{tag} OK LOGOUT Completed\r\n").as_bytes() ).await?;
                        break;
                    },
                    CommandName::Login => self.login(&mut session, &command).await.unwrap_or_else(|e| e).into_bytes(),
                    CommandName::Select => self.select(&mut session, &command).await.unwrap_or_else(|e| e).into_bytes(),
                    CommandName::List => self.list(&mut session, &command).await.unwrap_or_else(|e| e).into_bytes(),
                    CommandName::Status => self.status(&mut session, &command).await.unwrap_or_else(|e| e).into_bytes(),
                    CommandName::Fetch => self.fetch(&mut session, &command).await.unwrap_or_else(String::into_bytes),
                    CommandName::Uid => format!("{tag} BAD UID subcommand not supported\r\n").into_bytes(),
                    _ => format!("{tag} BAD Command not implemented\r\n").into_bytes(),
                };

                stream.write_all(&response).await?;
            }

            Ok(1)
        })
    }
}

pub struct ImapSession {
    //args: Vec<Vec<u8>>,
    logged_in_as : Option<String>,
    selected: Option<String>,
}

impl ImapSession {
    fn new() -> Self {
        Self {
            //args: Vec::new(),
            logged_in_as: None,
            selected: None,
        }
    }

    pub fn logged_in_as(&self) -> Option<&str> {
        self.logged_in_as.as_deref()
    }
    pub fn selected(&self) -> Option<&str> {
        self.selected.as_deref()
    }
}

fn ensure(condition: bool, tag: &str, reason: &str) -> Result<(), String> {
    match condition {
        true => Ok(()),
        false => Err(format!("{tag} BAD {reason}\r\n")),
    }
}

fn mailbox_error(tag: &str, cmd: &str, e: io::Error) -> String {
    match e.kind() {
        io::ErrorKind::NotFound => format!("{tag} NO [NONEXISTENT] Mailbox does not exist\r\n"),
        _ => format!("{tag} NO {cmd} failed\r\n"),
    }
}

fn paren_items(args: &[Vec<u8>]) -> Vec<String> {
    args.iter()
        .map(|a| String::from_utf8_lossy(a).trim_matches(|c| c == '(' || c == ')').to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect()
}

fn literal(name: &str, data: &[u8]) -> Vec<u8> {
    let mut part = format!("{name} {{{}}}\r\n", data.len()).into_bytes();
    part.extend_from_slice(data);
    part
}

fn parse_sequence_set(set: &str, max: u32) -> Option<Vec<RangeInclusive<u32>>> {
    let parse_number = |n: &str| -> Option<u32> {
        match n {
            "*" => Some(max),
            _ => n.parse::<u32>().ok().filter(|&n| n > 0),
        }
    };

    set.split(',')
        .map(|part| {
            let (start, end) = part.split_once(':').unwrap_or((part, part));
            let start = parse_number(start)?;
            let end = parse_number(end)?;
            Some(start.min(end)..=start.max(end))
        })
        .collect()
}

fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

struct Command {
    tag: String,
    name: CommandName,
    by_uid: bool,
    args: Vec<Vec<u8>>
}

impl Command {
    pub fn parse(line: &str) -> Result<Self, fmt::Error> {
        let line = line.trim_end_matches(|t| t == '\r' || t == '\n');
        let (tag, rest) = line.split_once(' ').ok_or(fmt::Error)?;
        let (name, rest) = rest.split_once(' ').unwrap_or((rest, ""));

        let by_uid = CommandName::from_str(name) == Ok(CommandName::Uid);
        let (name, rest) = match by_uid {
            true => rest.split_once(' ').unwrap_or((rest, "")),
            false => (name, rest),
        };

        // Tokenize args
        enum State {Start, Atom, Quote, Escape}
        let mut state: State = State::Start;

        let mut args: Vec<Vec<u8>> = Vec::new();
        let mut arg_buf: Vec<u8> = Vec::new();

        for &byte in rest.as_bytes() {
            match (&state, byte) {
                (State::Start, b' ') => {},
                (State::Start, b'"') => state = State::Quote,
                (State::Start, _) => { arg_buf.push(byte); state = State::Atom; },

                (State::Atom, b' ') => { args.push(std::mem::take(&mut arg_buf)); state = State::Start; },
                (State::Atom, _) => arg_buf.push(byte),

                (State::Quote, b'"') => { args.push(std::mem::take(&mut arg_buf)); state = State::Start; },
                (State::Quote, b'\r' | b'\n') => return Err(fmt::Error),
                (State::Quote, b'\\') => state = State::Escape,
                (State::Quote, _) => arg_buf.push(byte),

                (State::Escape, b'"' | b'\\') => { arg_buf.push(byte); state = State::Quote; },
                (State::Escape, _) => return Err(fmt::Error),
            }
        }

        match state {
            State::Start => {},
            State::Atom => {args.push(arg_buf);},
            _ => {return Err(fmt::Error)}
        }

        if let Ok(name) = CommandName::from_str(name)
            && !tag.is_empty()
        {
            return Ok( Self {tag: tag.to_string(), name, by_uid, args} )
        }else {
            return Err(fmt::Error)
        }
    }

    pub fn tag(&self) -> &str {
        self.tag.as_str()
    }
    pub fn name(&self) -> CommandName {
        self.name
    }
    pub fn by_uid(&self) -> bool {
        self.by_uid
    }
    pub fn args(&self) -> &Vec<Vec<u8>> {
        &self.args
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

impl CommandName {
    const ALL: [Self; 31] = [
        Self::Capability, Self::Noop, Self::Logout, Self::StartTls, Self::Authenticate,
        Self::Login, Self::Select, Self::Examine, Self::Create, Self::Delete,
        Self::Rename, Self::Subscribe, Self::Unsubscribe, Self::List, Self::Lsub,
        Self::Status, Self::Append, Self::Check, Self::Close, Self::Expunge,
        Self::Search, Self::Fetch, Self::Store, Self::Copy, Self::Uid,
        Self::Idle, Self::Namespace, Self::Unselect, Self::Move, Self::Enable, Self::Id
    ];

    fn to_string(&self) -> String {
        format!("{:?}", self).to_uppercase()
    }
}

impl FromStr for CommandName {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.to_uppercase();
        Self::ALL.into_iter().find(|c| c.to_string() == s).ok_or(())
    }
}
