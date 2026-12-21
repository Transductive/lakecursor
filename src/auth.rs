//! One deployment-wide credential. The dashboard, administration and ingestion
//! share the same trust boundary. Never accept identity from forwarded headers.
use anyhow::{Context, ensure};
use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::env;
use subtle::ConstantTimeEq;

#[derive(Clone)]
pub struct BasicAuth(Option<[u8; 32]>);

impl BasicAuth {
    pub fn from_env() -> anyhow::Result<Self> {
        fn optional(name: &str) -> anyhow::Result<Option<String>> {
            env::var_os(name)
                .map(|s| {
                    s.into_string()
                        .map_err(|_| anyhow::anyhow!("{name} must be UTF-8"))
                })
                .transpose()
        }
        let user = optional("LAKECURSOR_BASIC_USER")?;
        let password = optional("LAKECURSOR_BASIC_PASSWORD")?;
        let file = optional("LAKECURSOR_BASIC_PASSWORD_FILE")?;
        ensure!(
            file.is_none() || password.is_none(),
            "configure one Basic password source"
        );
        let password = if let Some(path) = file {
            Some(
                std::fs::read_to_string(path)
                    .context("reading Basic password file")?
                    .trim_end_matches(['\n', '\r'])
                    .to_owned(),
            )
        } else {
            password
        };
        Self::new(user.as_deref(), password.as_deref())
    }

    pub fn new(user: Option<&str>, password: Option<&str>) -> anyhow::Result<Self> {
        match (user, password) {
            (None, None) => Ok(Self(None)),
            (Some(u), Some(p))
                if !u.trim().is_empty()
                    && !p.trim().is_empty()
                    && !u.contains(':')
                    && !u.chars().chain(p.chars()).any(char::is_control) =>
            {
                let token = STANDARD.encode(format!("{u}:{p}"));
                Ok(Self(Some(Sha256::digest(token).into())))
            }
            _ => anyhow::bail!(
                "Basic Auth requires a nonempty user and password without control characters or a colon in the user"
            ),
        }
    }

    fn accepts(&self, value: Option<&str>) -> bool {
        let Some(expected) = self.0 else { return true };
        let Some((scheme, token)) = value.and_then(|s| s.split_once(' ')) else {
            return false;
        };
        scheme.eq_ignore_ascii_case("basic")
            && bool::from(expected.ct_eq(&Sha256::digest(token.trim_start_matches(' '))))
    }

    pub fn protect(self, routes: Router) -> Router {
        if self.0.is_none() {
            return routes;
        }
        routes.layer(from_fn_with_state(self, authorize))
    }
}

async fn authorize(State(auth): State<BasicAuth>, request: Request, next: Next) -> Response {
    let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
    if auth.accepts(values.next().and_then(|v| v.to_str().ok())) && values.next().is_none() {
        return next.run(request).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        [(
            header::WWW_AUTHENTICATE,
            "Basic realm=\"Lakecursor\", charset=\"UTF-8\"",
        )],
    )
        .into_response()
}

impl tonic::service::Interceptor for BasicAuth {
    fn call(&mut self, req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let mut values = req.metadata().get_all("authorization").iter();
        if self.0.is_none()
            || (self.accepts(values.next().and_then(|v| v.to_str().ok()))
                && values.next().is_none())
        {
            Ok(req)
        } else {
            Err(tonic::Status::unauthenticated(
                "Basic authentication required",
            ))
        }
    }
}
