#![doc = include_str!("../README.md")]

use std::fmt;
use std::time::Duration;

use serde_json::{Value, json};
use streaming_core_rs::socket::{self, Actions, Options, Protocol};
pub use streaming_core_rs::{Connection, Error, Event, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct User {
    pub nickname: String,
    pub uid: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DonationSource {
    pub page: String,
    pub idx: String,
    pub page_id: String,
    pub preset: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Donation {
    pub user: User,
    pub content: String,
    pub amount: i64,
    pub is_test: bool,
    /// 서버가 준 시각 값.
    pub timestamp: i64,
    pub source: DonationSource,
    pub platform: String,
    pub donation_type: String,
}

/// 로그인 정보. `Debug`는 이메일을 숨김
#[derive(Clone, PartialEq)]
pub struct StreamerData {
    pub login_type: String,
    pub idx: String,
    pub user_id: String,
    pub name: String,
    pub email: String,
    pub is_mobile: bool,
    pub is_ios: bool,
}

impl fmt::Debug for StreamerData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamerData")
            .field("name", &self.name)
            .field("idx", &"***")
            .field("email", &"***")
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct Weflab {
    connection: Connection<Donation>,
    streamer: StreamerData,
}

impl Weflab {
    /// `page_key`는 `https://weflab.com/page/<key>`의 마지막 부분.
    /// 비밀번호처럼 관리
    pub async fn connect(page_key: &str) -> Result<Self> {
        Self::connect_with(page_key, Options::default()).await
    }

    pub async fn connect_with(page_key: &str, options: Options) -> Result<Self> {
        let valid = !page_key.is_empty()
            && page_key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');

        if !valid {
            return Err(Error::InvalidArgument("invalid page key".into()));
        }

        let html = reqwest::Client::builder()
            .user_agent(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:146.0) Gecko/20100101 Firefox/146.0",
            )
            .timeout(Duration::from_secs(30))
            .build()?
            .get(format!("https://weflab.com/page/{page_key}"))
            .send()
            .await?
            .text()
            .await?;

        let streamer = parse_login_data(&html)?;
        let protocol = WeflabProtocol { idx: streamer.idx.clone() };

        let connection = socket::connect(protocol, options).await?;

        Ok(Self { connection, streamer })
    }

    pub fn streamer(&self) -> &StreamerData {
        &self.streamer
    }

    pub async fn next(&mut self) -> Option<Event<Donation>> {
        self.connection.next().await
    }

    pub async fn close(self) {
        self.connection.close().await;
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

fn number(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|n| i64::try_from(n).ok()))
        .or_else(|| value.as_f64().map(|n| n as i64))
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
}

fn parse_login_data(html: &str) -> Result<StreamerData> {
    let missing = || Error::NotFound("loginData not found (check the page key)".into());

    let mut remaining = html;

    let data = loop {
        let Some((_, after)) = remaining.split_once("loginData") else {
            return Err(missing());
        };

        remaining = after;

        let assignment = after.trim_start();

        let Some(object) = assignment.strip_prefix('=') else {
            continue;
        };

        let object = object.trim_start();

        let parsed = serde_json::Deserializer::from_str(object).into_iter::<Value>().next();

        let Some(Ok(data)) = parsed else {
            continue;
        };

        if !data.is_object() {
            continue;
        }

        break data;
    };

    let idx = text(&data["idx"]);

    if idx.is_empty() {
        return Err(missing());
    }

    Ok(StreamerData {
        login_type: text(&data["login_type"]),
        idx,
        user_id: text(&data["userid"]),
        name: text(&data["user"]["name"]),
        email: text(&data["user"]["email"]),
        is_mobile: data["mobile"].as_bool().unwrap_or(false),
        is_ios: data["ios"].as_bool().unwrap_or(false),
    })
}

struct WeflabProtocol {
    idx: String,
}

fn parse_donation(json: &str) -> Result<Option<Donation>> {
    let packet: Value = serde_json::from_str(json)?;

    if packet[0] != "msg" {
        return Ok(None);
    }

    let body = &packet[1];

    // join 등의 연결 제어 메시지는 후원으로 처리하지 않음.
    if body["type"] == "join" {
        return Ok(None);
    }

    let data = &body["data"];

    let Some(amount) = number(&data["value"]) else {
        return Ok(None);
    };

    Ok(Some(Donation {
        user: User { nickname: text(&data["uname"]), uid: text(&data["uid"]) },
        content: text(&data["msg"]),
        amount,
        is_test: body["type"] == "test_donation",
        timestamp: number(&data["time"]).unwrap_or(0),
        source: DonationSource {
            page: text(&body["page"]),
            idx: text(&body["idx"]),
            page_id: text(&body["pageid"]),
            preset: text(&body["preset"]),
        },
        platform: text(&data["platform"]),
        donation_type: text(&data["type"]),
    }))
}

impl Protocol for WeflabProtocol {
    type Message = Donation;
    type Command = std::convert::Infallible;

    async fn url(&mut self) -> Result<String> {
        let idx = &self.idx;

        Ok(format!(
            "wss://ssmain.weflab.com/socket.io/?idx={idx}&type=page&page=chat&EIO=4&transport=websocket"
        ))
    }

    fn on_text(&mut self, message: &str, actions: &mut Actions<Donation>) -> Result<()> {
        if message == "2" {
            actions.send.push("3".into());
        } else if message.starts_with('0') {
            actions.send.push("40".into());
        } else if message.starts_with("40") {
            let join = json!(["msg", {"type": "join","page": "page","idx": self.idx,"pageid": "alert","preset": "0"}]);

            actions.send.push(format!("42{join}"));
            actions.ready = true;
        } else if let Some(payload) = message.strip_prefix("42") {
            if let Some(donation) = parse_donation(payload)? {
                actions.emit.push(donation);
            }
        } else if message.starts_with("41") || message.starts_with("44") {
            actions.close = Some("disconnected by server".into());
        }

        Ok(())
    }

    fn keepalive(&self) -> Option<Duration> {
        Some(Duration::from_secs(12))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_login_data_with_nested_objects() {
        let html = r#"
            <script>
                var loginData = {
                    "idx": 12,
                    "user": {
                        "name": "n",
                        "email": "e"
                    },
                    "userid": "u",
                    "login_type": "g",
                    "mobile": false,
                    "ios": false
                };
                init();
            </script>
        "#;

        let data = parse_login_data(html).unwrap();

        assert_eq!((data.idx.as_str(), data.name.as_str()), ("12", "n"));
        assert!(!format!("{data:?}").contains("12"));
    }

    #[test]
    fn finds_login_data_after_another_reference() {
        let html = r#"
            <script>
                console.log(loginData);
                var loginData = {
                    "idx": "123",
                    "user": {
                        "name": "tester",
                        "email": "test@example.com"
                    }
                };
            </script>
        "#;

        let data = parse_login_data(html).unwrap();

        assert_eq!(data.idx, "123");
        assert_eq!(data.name, "tester");
    }

    #[test]
    fn ignores_non_donation_messages() {
        let packet = r#"["msg",{"type":"join","data":{"value":1000}}]"#;

        assert!(parse_donation(packet).unwrap().is_none());
    }

    #[test]
    fn parses_decimal_donation_amount() {
        let packet = r#"["msg",{
            "type":"donation",
            "data":{
                "uname":"tester",
                "uid":"123",
                "msg":"hello",
                "value":1000.5,
                "time":1,
                "platform":"soop",
                "type":"donation"
            }
        }]"#;

        let donation = parse_donation(packet).unwrap().unwrap();

        assert_eq!(donation.amount, 1000);
    }

    #[test]
    fn handshake_then_donation() {
        let mut protocol = WeflabProtocol { idx: "12".into() };
        let mut actions = Actions::default();

        protocol.on_text(r#"0{"sid":"x"}"#, &mut actions).unwrap();

        protocol.on_text(r#"40{"sid":"y"}"#, &mut actions).unwrap();

        assert!(actions.ready);
        assert_eq!(actions.send[0], "40");
        assert!(actions.send[1].starts_with("42[\"msg\""));

        protocol
            .on_text(
                r#"42["msg",{
                    "type":"test_donation",
                    "page":"page",
                    "idx":12,
                    "pageid":"chat",
                    "preset":"0",
                    "data":{
                        "uname":"n",
                        "uid":"u",
                        "msg":"hi",
                        "value":"1000",
                        "time":1,
                        "platform":"soop",
                        "type":"b"
                    }
                }]"#,
                &mut actions,
            )
            .unwrap();

        assert_eq!((actions.emit[0].amount, actions.emit[0].is_test), (1000, true));

        protocol.on_text(r#"42["pong",{"platform":"x"}]"#, &mut actions).unwrap();

        assert_eq!(actions.emit.len(), 1);
    }
}
